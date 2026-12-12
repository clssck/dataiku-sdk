/**
 * Collect `omp -p --mode json` one event at a time. Only `message_end` is
 * authoritative; deltas, turn snapshots and the final conversation copy
 * are never included in the recording. Keep the valid prefix for diagnostics
 * if a run is incomplete, but never let it authorize grading or cleanup.
 */
import { asRecord, } from "../../src/utils/records.js";

export interface CollectedAgentEvents {
	/** Session-log jsonl: a `session` header, `model_change` and `message` records. */
	jsonl: string;
	/** The stream was well formed and ended its run with a terminal `agent_end`. */
	complete: boolean;
}

/** Replacement for the API key; the runner's reports use the same marker. */
const REDACTED = "[redacted]";

const ASSISTANT_FIELDS = [
	"provider",
	"model",
	"stopReason",
	"errorMessage",
	"errorStatus",
	"timestamp",
	"completedAt",
	"duration",
	"ttft",
];
const TOOL_RESULT_FIELDS = [
	"toolCallId",
	"toolName",
	"isError",
	"noop",
	"useless",
	"prunedAt",
	"timestamp",
];
const OTHER_MESSAGE_FIELDS = ["customType", "summary", "synthetic", "steering", "timestamp",];

// Bound one wire event, including OMP's final snapshot of the conversation.
const MAX_EVENT_BYTES = 64 * 1024 * 1024;

export async function collectAgentEvents(
	stream: ReadableStream<Uint8Array>,
	apiKey: string,
): Promise<CollectedAgentEvents> {
	const projection = new EventProjection(apiKey,);
	let line = "";
	let lineBytes = 0;
	const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true, },);
	const reader = stream.getReader();
	try {
		for (let chunk = await reader.read(); !chunk.done; chunk = await reader.read()) {
			// After a failure keep draining, so the child never blocks on a full pipe.
			if (projection.failed) continue;
			const bytes = chunk.value;
			let offset = 0;
			while (offset < bytes.length && !projection.failed) {
				const newline = bytes.indexOf(0x0a, offset,);
				const end = newline < 0 ? bytes.length : newline;
				lineBytes += end - offset;
				if (lineBytes > MAX_EVENT_BYTES) {
					projection.failed = true;
					break;
				}
				try {
					// Decode through one newline at a time so an invalid byte can't
					// discard earlier complete records in the same read.
					line += decoder.decode(bytes.subarray(offset, end,), { stream: newline < 0, },);
					if (newline >= 0) {
						projection.accept(line,);
						line = "";
						lineBytes = 0;
					}
				} catch {
					// UTF-8 and JSON errors may quote input. Never log them.
					projection.failed = true;
				}
				offset = end + 1;
			}
		}
		if (!projection.failed) projection.accept(line + decoder.decode(),);
	} catch {
		// A failed read or a character split by the end of the stream: truncated output.
		projection.failed = true;
	} finally {
		reader.releaseLock();
	}
	return projection.result();
}

// JSON.parse keeps only the last value of a repeated key. On an already
// valid object, count its outer field separators to reject ambiguous event
// types and terminal flags. Nested messages have their own unrelated keys.
function ambiguousEnvelope(line: string, event: Record<string, unknown>,): boolean {
	let depth = 0;
	let quoted = false;
	let fields = 0;
	for (const [token,] of line.matchAll(/\\.|["{}[\]:]/g,)) {
		if (token === '"') quoted = !quoted;
		else if (!quoted) {
			if (token === "{" || token === "[") depth++;
			else if (token === "}" || token === "]") depth--;
			else if (token === ":" && depth === 1) fields++;
		}
	}
	return fields !== Object.keys(event,).length;
}

class EventProjection {
	readonly #redactor: SecretRedactor;
	readonly #records: string[] = [];
	failed = false;
	#sawHeader = false;
	#runStarted = false;
	#terminal = false;
	#model: string | undefined;

	constructor(apiKey: string,) {
		this.#redactor = new SecretRedactor(apiKey,);
	}

	accept(line: string,): void {
		if (!line.trim()) return;
		const event = asRecord(JSON.parse(line,),);
		const type = event?.["type"];
		if (!event || typeof type !== "string" || !type || ambiguousEnvelope(line, event,)) {
			this.failed = true;
			return;
		}
		if (this.#sawHeader !== (type !== "session")) {
			this.failed = true;
			return;
		}
		switch (type) {
			case "session":
				this.#sawHeader = true;
				this.#emit({
					type,
					...scalars(event, ["version", "id",],),
					timestamp: isoTimestamp(event["timestamp"],),
				},);
				break;
			case "agent_start":
				this.#runStarted = true;
				this.#terminal = false;
				break;
			case "message_end":
				if (!this.#runStarted) this.failed = true;
				else this.#message(event,);
				break;
			case "agent_end":
				// isTerminal: false is a paused loop, not a completed run.
				this.#terminal = this.#runStarted && event["isTerminal"] === true;
				this.#runStarted = false;
				break;
			case "message":
			case "model_change":
				// Session files are not the live event protocol.
				this.failed = true;
				break;
		}
	}

	result(): CollectedAgentEvents {
		// Check separators too, in case the supplied key spans NDJSON framing.
		const jsonl = this.#records.length === 0 ? "" : `${this.#records.join("\n",)}\n`;
		const framingLeaks = this.#redactor.leaks(jsonl,);
		return {
			jsonl: framingLeaks ? "" : jsonl,
			complete: !this.failed && !framingLeaks && this.#terminal,
		};
	}

	#message(event: Record<string, unknown>,): void {
		const message = asRecord(event["message"],);
		const role = message?.["role"];
		if (!message || typeof role !== "string") {
			this.failed = true;
			return;
		}
		const timestamp = isoTimestamp(message["timestamp"],) ?? isoTimestamp(event["timestamp"],);
		if (role === "assistant") {
			const model = qualifiedModel(message["provider"], message["model"],);
			if (model !== undefined && model !== this.#model) {
				this.#model = model;
				this.#emit({ type: "model_change", timestamp, model, },);
			}
		}
		this.#emit({ type: "message", timestamp, message: projectMessage(role, message,), },);
	}

	#emit(record: Record<string, unknown>,): void {
		if (this.failed) return;
		const line = this.#redactor.serialize(record,);
		// Only a key that spans JSON syntax gets here; drop the record rather than leak it.
		if (this.#redactor.leaks(line,)) {
			this.failed = true;
			return;
		}
		this.#records.push(line,);
	}
}

/** `provider/model`, without doubling a provider prefix the model id already carries. */
function qualifiedModel(provider: unknown, model: unknown,): string | undefined {
	if (typeof model !== "string" || model === "") return undefined;
	if (typeof provider !== "string" || provider === "" || model.startsWith(`${provider}/`,)) {
		return model;
	}
	return `${provider}/${model}`;
}

function projectMessage(role: string, message: Record<string, unknown>,): Record<string, unknown> {
	return {
		role,
		content: projectContent(message["content"], role,),
		...(role === "assistant" ? { usage: projectUsage(message["usage"],), } : {}),
		...scalars(
			message,
			role === "assistant"
				? ASSISTANT_FIELDS
				: role === "toolResult"
				? TOOL_RESULT_FIELDS
				: OTHER_MESSAGE_FIELDS,
		),
	};
}

/** Text and tool calls; media keep their type only; thinking and provider-native blocks go. */
function projectContent(content: unknown, role: string,): unknown {
	if (typeof content === "string") {
		return role === "toolResult" || role === "assistant"
			? [{ type: "text", text: content, },]
			: content;
	}
	if (!Array.isArray(content,)) return undefined;
	const blocks: Record<string, unknown>[] = [];
	for (const part of content) {
		const block = asRecord(part,);
		if (!block) continue;
		const type = block["type"];
		if (type === "text" && typeof block["text"] === "string") {
			blocks.push({ type, text: block["text"], },);
		} else if (type === "toolCall") {
			blocks.push({ type, ...scalars(block, ["id", "name",],), arguments: block["arguments"], },);
		} else if (type === "image" || type === "audio") {
			blocks.push(scalars(block, ["type", "mimeType",],),);
		}
	}
	return blocks;
}

/** Keep only the token counts and cost the report reads. */
function projectUsage(value: unknown,): Record<string, unknown> | undefined {
	const usage = asRecord(value,);
	if (!usage) return undefined;
	const cost = asRecord(usage["cost"],);
	return {
		...scalars(usage, ["input", "output", "cacheRead", "cacheWrite", "totalTokens",],),
		...(cost ? { cost: scalars(cost, ["total",],), } : {}),
	};
}

/** The listed fields of `source` that hold a string, number or boolean. */
function scalars(
	source: Record<string, unknown>,
	keys: readonly string[],
): Record<string, unknown> {
	return Object.fromEntries(
		keys.flatMap((key,) => {
			const value = source[key];
			return typeof value === "string" || typeof value === "number" || typeof value === "boolean"
				? [[key, value,],]
				: [];
		},),
	);
}

/** Session records carry ISO timestamps; messages carry epoch milliseconds. */
function isoTimestamp(value: unknown,): string | undefined {
	if (typeof value === "string") return value === "" ? undefined : value;
	if (typeof value !== "number") return undefined;
	const date = new Date(value,);
	return Number.isNaN(date.getTime(),) ? undefined : date.toISOString();
}

class SecretRedactor {
	/** The key as written, JSON-escaped (also ASCII-only) and escaped twice; longest first. */
	readonly #forms: readonly string[];
	/** Replacement chosen not to contain a form of the key itself. */
	readonly #mask: string;

	constructor(apiKey: string,) {
		if (apiKey === "") {
			this.#forms = [];
			this.#mask = REDACTED;
			return;
		}
		const escaped = JSON.stringify(apiKey,).slice(1, -1,);
		const asciiEscaped = escaped.replace(
			/[^\x00-\x7f]/g,
			(char,) => `\\u${char.charCodeAt(0,).toString(16,).padStart(4, "0",)}`,
		);
		const forms = new Set([
			apiKey,
			escaped,
			asciiEscaped,
			...[escaped, asciiEscaped,].map((form,) => JSON.stringify(form,).slice(1, -1,),),
		],);
		this.#forms = [...forms,].sort((left, right,) => right.length - left.length,);
		this.#mask = [REDACTED, "(hidden)",].find((marker,) => !this.leaks(JSON.stringify(marker,),),)
			?? "";
	}

	leaks(text: string,): boolean {
		return this.#forms.some((form,) => text.includes(form,),);
	}

	serialize(record: Record<string, unknown>,): string {
		// In the common case the key doesn't require escaping and isn't
		// present. Don't deep-copy every command and response to redact it.
		if (this.#forms.length <= 1) {
			const line = JSON.stringify(record,);
			if (!this.leaks(line,)) return line;
		}
		return JSON.stringify(this.#value(record,),);
	}

	#value(value: unknown,): unknown {
		if (this.#forms.length === 0) return value;
		if (typeof value === "string") return this.#text(value,);
		if (typeof value === "number") return this.leaks(String(value,),) ? this.#mask : value;
		if (Array.isArray(value,)) return value.map((item,) => this.#value(item,),);
		const record = asRecord(value,);
		if (!record) return value;
		// fromEntries keeps a `__proto__` key an own property, as JSON.parse made it.
		return Object.fromEntries(
			Object.entries(record,).map(([key, item,],) => [this.#text(key,), this.#value(item,),],),
		);
	}

	#text(text: string,): string {
		let redacted = text;
		for (const form of this.#forms) {
			if (redacted.includes(form,)) redacted = redacted.replaceAll(form, this.#mask,);
		}
		// Replacing can join a new occurrence, and escaping can spell one (a newline as `\n`).
		return this.leaks(redacted,) || this.leaks(JSON.stringify(redacted,),) ? this.#mask : redacted;
	}
}
