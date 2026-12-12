import { describe, expect, it, } from "bun:test";

import { collectAgentEvents, } from "../scripts/agent-eval/agent-events.js";
import { parseSessionLog, } from "../scripts/agent-eval/session-log.js";

const encoder = new TextEncoder();
const startedAt = "2026-10-12T10:00:00.000Z";
const epoch = Date.parse(startedAt,);
const header = { type: "session", id: "s1", version: 3, timestamp: startedAt, cwd: "/omit-cwd", };
const start = { type: "agent_start", };
const end = { type: "agent_end", messages: [], isTerminal: true, yielded: true, };
const userText = "Vérifier 中文 𝄞";
const user = { role: "user", content: userText, timestamp: epoch + 1, };
const key = "fake-eval-api-key";

function ndjson(...events: unknown[]): string {
	return `${events.map((event,) => JSON.stringify(event,),).join("\n",)}\n`;
}

function byteStream(input: string | Uint8Array, size: number,): ReadableStream<Uint8Array> {
	const bytes = typeof input === "string" ? encoder.encode(input,) : input;
	let offset = 0;
	return new ReadableStream({
		pull(controller,) {
			if (offset >= bytes.length) controller.close();
			else {
				controller.enqueue(bytes.subarray(offset, offset + size,),);
				offset += size;
			}
		},
	},);
}

function messageEnd(message: unknown,): object {
	return { type: "message_end", message, };
}

describe("collectAgentEvents", () => {
	it("reads the authoritative messages, actual model, DSS activity and answer across byte boundaries", async () => {
		const command = "dss scenario get nightly --project-key P1";
		const code = 'subprocess.run(["dss", "recipe", "list", "--project-key", "P1"])';
		const assistant = {
			role: "assistant",
			provider: "deepseek",
			model: "deepseek-v4-flash",
			content: [
				{ type: "thinking", thinking: "omit-thinking", },
				{ type: "redactedThinking", data: "omit-thinking-data", },
				{ type: "toolCall", id: "t1", name: "bash", arguments: { command, }, rawBlock: "omit-block", },
				{ type: "toolCall", id: "t2", name: "eval", arguments: { code, }, },
			],
			usage: {
				input: 10,
				output: 5,
				cacheRead: 100,
				cacheWrite: 20,
				totalTokens: 135,
				cost: { total: 0.01, },
				server: { private: "omit-provider-usage", },
			},
			providerPayload: { private: "omit-provider-data", },
			timestamp: epoch + 2,
		};
		const error = '{"type":"error","error":"Unknown action","code":"usage_error","exitCode":1}';
		const toolResult = {
			role: "toolResult",
			toolCallId: "t1",
			toolName: "bash",
			content: [{ type: "text", text: error, },],
			isError: true,
			details: { duplicate: "omit-details", },
			timestamp: epoch + 3,
		};
		const evalResult = {
			...toolResult,
			toolCallId: "t2",
			toolName: "eval",
			content: [{ type: "text", text: '[{"name":"transform"}]', },],
			isError: false,
			timestamp: epoch + 4,
		};
		const answer = {
			...assistant,
			model: "deepseek/deepseek-v4-flash",
			content: [{ type: "text", text: "Vérifié 𝄞", textSignature: "omit-signature", },],
			usage: {
				input: 4,
				output: 6,
				cacheRead: 150,
				cacheWrite: 0,
				totalTokens: 160,
				cost: { total: 0.02, },
			},
			timestamp: epoch + 5,
		};
		const snapshot = { ...assistant, content: [{ type: "text", text: "omit-partial", },], };
		const input = ndjson(
			header,
			start,
			{ type: "turn_start", },
			{ type: "message_start", message: snapshot, },
			messageEnd(user,),
			{ type: "message_update", assistantMessageEvent: { partial: snapshot, }, message: snapshot, },
			messageEnd(assistant,),
			{ type: "tool_execution_start", toolCallId: "t1", toolName: "bash", args: { command, }, },
			{ type: "tool_execution_end", toolCallId: "t1", toolName: "bash", result: toolResult, },
			messageEnd(toolResult,),
			messageEnd(evalResult,),
			{ type: "turn_end", message: assistant, toolResults: [toolResult, evalResult,], },
			{ ...end, isTerminal: false, messages: [assistant, toolResult, evalResult,], },
			start,
			{ type: "turn_start", },
			messageEnd(answer,),
			{ type: "turn_end", message: answer, toolResults: [], },
			{ ...end, messages: [user, assistant, toolResult, evalResult, answer,], },
		);

		const collection = await collectAgentEvents(byteStream(input, 1,), key,);
		expect(collection.complete,).toBe(true,);
		expect(await collectAgentEvents(byteStream(input, 64 * 1024,), key,),).toEqual(collection,);
		expect(parseSessionLog(collection.jsonl, "process",),).toMatchObject({
			model: "deepseek/deepseek-v4-flash",
			startedAt,
			endedAt: new Date(epoch + 5,).toISOString(),
			toolCalls: 2,
			toolCallsByTool: { bash: 1, eval: 1, },
			dssInvocations: [
				{
					tool: "bash",
					toolCallId: "t1",
					argv: ["scenario", "get", "nightly", "--project-key", "P1",],
				},
				{ tool: "eval", toolCallId: "t2", argv: ["recipe", "list", "--project-key", "P1",], },
			],
			dssResults: [
				{ text: error, direct: true, failed: true, },
				{ text: '[{"name":"transform"}]', direct: false, failed: false, },
			],
			failedDssCalls: [{ code: "usage_error", exitCode: 1, },],
			turns: { count: 2, firstTurnContextTokens: 130, lastTurnContextTokens: 154, },
			tokens: { input: 14, output: 11, cacheRead: 250, cacheWrite: 20, total: 295, cost: 0.03, },
			finalAnswer: "Vérifié 𝄞",
		},);
		const records = collection.jsonl.trimEnd().split("\n",).map((line,) => JSON.parse(line,),);
		expect(records,).toMatchObject([
			{ type: "session", timestamp: startedAt, },
			{ type: "message", message: user, },
			{ type: "model_change", model: "deepseek/deepseek-v4-flash", },
			{ type: "message", message: { role: "assistant", timestamp: epoch + 2, }, },
			{
				type: "message",
				message: { role: "toolResult", toolName: "bash", toolCallId: "t1", isError: true, },
			},
			{
				type: "message",
				message: { role: "toolResult", toolName: "eval", toolCallId: "t2", isError: false, },
			},
			{ type: "message", message: { role: "assistant", timestamp: epoch + 5, }, },
		],);
		expect(collection.jsonl,).not.toContain("omit-",);
	});

	it("discards long duplicates without treating their message or terminal fields as events", async () => {
		const message = { role: "assistant", content: [{ type: "text", text: "actual answer", },], };
		const snapshot = { ...message, content: "snapshot 𝄞 ".repeat(75_000,), };
		const baseline = await collectAgentEvents(
			byteStream(ndjson(header, start, messageEnd(message,), end,), 4096,),
			key,
		);
		const input = ndjson(
			header,
			start,
			messageEnd(message,),
			{ type: "message_update", message: snapshot, },
			{ message: snapshot, type: "message_update", },
			{ type: "turn_end", message: snapshot, },
			{ type: "notice", ignored: { type: "agent_end", isTerminal: true, }, },
			{ messages: [snapshot, snapshot,], isTerminal: true, type: "agent_end", },
		);
		expect(baseline.complete,).toBe(true,);
		expect(await collectAgentEvents(byteStream(input, 4096,), key,),).toEqual(baseline,);
		expect(await collectAgentEvents(byteStream(input, Number.MAX_SAFE_INTEGER,), key,),).toEqual(
			baseline,
		);
	});

	it("redacts the raw and escaped key in all retained fields while keeping unrelated text and arguments", async () => {
		for (const secret of [key, 'opaque-𝄞-"\\\n-credential', "[redacted]",]) {
			const mask = secret === "[redacted]" ? "(hidden)" : "[redacted]";
			const escaped = JSON.stringify(secret,).slice(1, -1,);
			const twiceEscaped = JSON.stringify(escaped,).slice(1, -1,);
			const asciiEscaped = escaped.replace("𝄞", "\\ud834\\udd1e",);
			const twiceAsciiEscaped = JSON.stringify(asciiEscaped,).slice(1, -1,);
			const input = ndjson(
				{ ...header, id: `session:${escaped}`, cwd: secret, },
				start,
				messageEnd({ ...user, content: `prompt:${secret}`, },),
				messageEnd({
					role: "assistant",
					provider: "deepseek",
					model: `model:${escaped}`,
					content: [{
						type: "toolCall",
						id: `call:${secret}`,
						name: "bash",
						arguments: {
							command: `dss project list # ${twiceEscaped}`,
							nested: [{ [`key:${secret}`]: `value:${escaped}`, untouched: "keep", },],
						},
					},],
					providerPayload: { secret, },
				},),
				messageEnd({
					role: "toolResult",
					toolCallId: `call:${secret}`,
					toolName: "bash",
					content: [{ type: "text", text: `result:${twiceAsciiEscaped}`, },],
					isError: false,
					details: { secret, },
				},),
				messageEnd({
					role: "assistant",
					content: [{ type: "text", text: `answer:${secret}`, },],
					errorMessage: `error:${twiceEscaped}`,
				},),
				{ ...end, messages: [{ secret, },], },
			);
			const collection = await collectAgentEvents(byteStream(input, 7,), secret,);
			expect(collection.complete,).toBe(true,);
			for (const form of [secret, escaped, twiceEscaped, asciiEscaped, twiceAsciiEscaped,]) {
				expect(collection.jsonl,).not.toContain(form,);
			}
			expect(collection.jsonl,).toContain(`"key:${mask}":"value:${mask}","untouched":"keep"`,);
			expect(collection.jsonl,).toContain(`"content":"prompt:${mask}"`,);
			expect(collection.jsonl,).toContain(`"errorMessage":"error:${mask}"`,);
			expect(parseSessionLog(collection.jsonl,),).toMatchObject({
				model: `deepseek/model:${mask}`,
				dssInvocations: [{ toolCallId: `call:${mask}`, argv: ["project", "list",], },],
				dssResults: [{ text: `result:${mask}`, },],
				finalAnswer: `answer:${mask}`,
			},);
		}
	});

	it("fails closed on invalid, non-terminal or truncated input without losing earlier records", async () => {
		const prefix = ndjson(header, start, messageEnd(user,),);
		const valid = `${prefix}${ndjson(end,)}`;
		const partial = await collectAgentEvents(byteStream(prefix, 16,), key,);
		expect(partial.complete,).toBe(false,);
		expect(partial.jsonl,).toContain(userText,);
		for (
			const suffix of [
				"",
				ndjson({ ...end, isTerminal: false, },),
				ndjson({ ...end, isTerminal: "true", },),
				ndjson({ type: "agent_end", messages: [{ isTerminal: true, },], },),
				'{"type":"agent_end","isTerminal":true,"messages":[{"content":"cut',
				'{"type":"agent_end","isTerminal":true,"messages":[0,]}\n',
				'{"type":"message_update","partial":[0e,2]}\n',
				'{"type":"message_update","partial":"\\u0z00"}\n',
				'{"type":"message_update","type":"agent_end","isTerminal":true}\n',
				'{"type":"agent_end","isTerminal":false,"isTerminal":true}\n',
				ndjson(end, messageEnd({ role: "assistant", content: "late answer", },),),
				'{"type":"message_end","message":[]}\n',
				`broken ${key}\n${ndjson(end,)}`,
			]
		) {
			expect(await collectAgentEvents(byteStream(prefix + suffix, 5,), key,),).toEqual(partial,);
		}
		const bytes = encoder.encode(valid,);
		for (let offset = encoder.encode(prefix,).length; offset < bytes.length - 1; offset++) {
			expect(await collectAgentEvents(byteStream(bytes.subarray(0, offset,), 9,), key,),).toEqual(
				partial,
			);
		}
		expect(await collectAgentEvents(byteStream(valid.trimEnd(), 1,), key,),).toEqual({
			...partial,
			complete: true,
		},);
		expect(await collectAgentEvents(byteStream(`${valid}junk`, 1024,), key,),).toEqual(partial,);
	});

	it("does not trust empty, text or legacy session streams", async () => {
		const legacy = ndjson(
			header,
			{ type: "model_change", model: "deepseek/mock", },
			{ type: "message", message: user, },
		);
		for (const input of ["", `plain answer ${key}\n`, legacy, ndjson(header, end,), "[]\n",]) {
			const result = await collectAgentEvents(byteStream(input, 2,), key,);
			expect(result.complete,).toBe(false,);
			expect(result.jsonl,).not.toContain(userText,);
			expect(result.jsonl,).not.toContain(key,);
		}
	});

	it("keeps valid lines ahead of corrupt UTF-8 in the same chunk or a failed read", async () => {
		const prefix = ndjson(header, start, messageEnd(user,),);
		const validBytes = encoder.encode(prefix,);
		const partial = await collectAgentEvents(byteStream(validBytes, validBytes.length,), key,);
		for (const bad of [0xff, 0xf0,]) {
			const bytes = new Uint8Array(validBytes.length + 1,);
			bytes.set(validBytes,);
			bytes[validBytes.length] = bad;
			expect(await collectAgentEvents(byteStream(bytes, bytes.length,), key,),).toEqual(partial,);
		}
		let sent = false;
		const errors = new ReadableStream<Uint8Array>({
			pull(controller,) {
				if (sent) controller.error(new Error(key,),);
				else {
					controller.enqueue(validBytes,);
					sent = true;
				}
			},
		},);
		expect(await collectAgentEvents(errors, key,),).toEqual(partial,);
	});
});
