import type * as MessagingChannelSecrets from "../utils/messaging-channel-secrets.js";
import { redactLogText, } from "../utils/secret-sanitize.js";
import type * as AdminCommands from "./commands/admin.js";
import type * as ConnectionCommands from "./commands/connection.js";
import type * as UserCommands from "./commands/user.js";
import { FLAG_ALIASES, isFlagValueToken, rawPositionals, } from "./flags.js";
import { commandSyntaxKeys, commandSyntaxTree, type SyntaxNode, } from "./syntax.js";

/** Flags whose whole value is a secret. */
const SENSITIVE_ARGV_VALUE_FLAGS: Record<string, true> = {
	"api-key": true,
	repository: true,
};

type ValueSanitizer = (value: unknown,) => unknown;

/**
 * Domain sanitizers for resources whose JSON payloads carry credentials a
 * key-pair scan cannot see (user `secrets` arrays, connection credential
 * objects, SMTP session properties). Loaded on first use, like the command
 * modules that own them.
 */
const RESOURCE_SECRET_SANITIZERS: Record<string, () => ValueSanitizer> = {
	user: () => (require("./commands/user.js",) as typeof UserCommands).sanitizeUserSecrets,
	connection: () =>
		(require("./commands/connection.js",) as typeof ConnectionCommands).sanitizeConnectionSecrets,
	"messaging-channel": () =>
		(require("../utils/messaging-channel-secrets.js",) as typeof MessagingChannelSecrets)
			.sanitizeMessagingChannelSecrets,
	// Scenario reporters embed messaging-channel configurations.
	scenario: () =>
		(require("../utils/messaging-channel-secrets.js",) as typeof MessagingChannelSecrets)
			.sanitizeMessagingChannelSecrets,
	// Admin payloads (settings, variables, license, audit parameters) keep only their structure.
	admin: () => (require("./commands/admin.js",) as typeof AdminCommands).sanitizeAdminPayload,
};

/** Usage placeholders that mark an inline JSON value: `JSON`, `'{...}'`, `'{"k":"v"}'`. */
const JSON_VALUE_PLACEHOLDER = /^(?:JSON$|'[[{])/;

interface ValueFlags {
	json: Set<string>;
	/** Flags some command declares with a plain value; `--content` is both. */
	plain: Set<string>;
}

let valueFlags: ValueFlags | undefined;

function collectValueFlags(nodes: SyntaxNode[], found: ValueFlags,): void {
	for (const node of nodes) {
		if (typeof node === "string" || "arg" in node) continue;
		if ("flag" in node) {
			if (node.value !== undefined) {
				const kind = JSON_VALUE_PLACEHOLDER.test(node.value,) ? found.json : found.plain;
				kind.add(FLAG_ALIASES[node.flag] ?? node.flag,);
			}
			continue;
		}
		for (const alternative of "optional" in node ? node.optional : node.oneOf) {
			collectValueFlags(alternative, found,);
		}
	}
}

/**
 * Flags any command's usage line declares with a value. The union across
 * commands applies to every step, so a step naming an unknown command still
 * cannot echo a credential.
 */
function declaredValueFlags(): ValueFlags {
	if (!valueFlags) {
		valueFlags = { json: new Set(), plain: new Set(), };
		for (const key of commandSyntaxKeys()) {
			const [resource = "", action = "",] = key.split(".",);
			collectValueFlags(commandSyntaxTree(resource, action,) ?? [], valueFlags,);
		}
	}
	return valueFlags;
}

/**
 * Redact credentials inside an inline JSON value while keeping the rest
 * readable. An unparseable value cannot be inspected safely, so it is replaced
 * in full unless the flag also takes plain text (`wiki --content TEXT`).
 */
function redactInlineJson(
	value: string,
	flagName: string,
	resource: string | undefined,
): string {
	let parsed: unknown;
	try {
		parsed = JSON.parse(value,);
	} catch {
		return declaredValueFlags().plain.has(flagName,) ? redactLogText(value,) : "***";
	}
	const sanitizer = resource !== undefined && Object.hasOwn(RESOURCE_SECRET_SANITIZERS, resource,)
		? RESOURCE_SECRET_SANITIZERS[resource]()
		: undefined;
	// Re-serialize only when the domain sanitizer changed something, so clean
	// values keep their original spelling.
	const sanitized = sanitizer ? JSON.stringify(sanitizer(parsed,),) : undefined;
	const text = sanitized !== undefined && sanitized !== JSON.stringify(parsed,) ? sanitized : value;
	return redactLogText(text,);
}

/** A batch step's argv as echoed in output: every token scrubbed, known secret values masked. */
export function redactArgv(argv: string[],): string[] {
	const resource = rawPositionals(argv,)[0];
	const redactValue = (flagName: string, value: string,): string =>
		SENSITIVE_ARGV_VALUE_FLAGS[flagName] === true
			? "***"
			: declaredValueFlags().json.has(flagName,)
			? redactInlineJson(value, flagName, resource,)
			: redactLogText(value,);
	const redacted: string[] = [];
	for (let index = 0; index < argv.length; index++) {
		const arg = argv[index];
		if (arg === "--") {
			redacted.push(arg, ...argv.slice(index + 1,).map((token,) => redactLogText(token,),),);
			break;
		}
		if (!arg.startsWith("--",)) {
			redacted.push(redactLogText(arg,),);
			continue;
		}
		const eqIdx = arg.indexOf("=",);
		const rawFlagName = eqIdx === -1 ? arg.slice(2,) : arg.slice(2, eqIdx,);
		const flagName = FLAG_ALIASES[rawFlagName] ?? rawFlagName;
		if (eqIdx !== -1) {
			const token = `${arg.slice(0, eqIdx + 1,)}${redactValue(flagName, arg.slice(eqIdx + 1,),)}`;
			// A masked value keeps its `***`; other tokens may still name a credential (`--password=x`).
			redacted.push(SENSITIVE_ARGV_VALUE_FLAGS[flagName] === true ? token : redactLogText(token,),);
			continue;
		}
		redacted.push(redactLogText(arg,),);
		if (
			SENSITIVE_ARGV_VALUE_FLAGS[flagName] !== true && !declaredValueFlags().json.has(flagName,)
		) continue;
		const next = argv[index + 1];
		if (next !== undefined && isFlagValueToken(next,)) {
			redacted.push(redactValue(flagName, next,),);
			index++;
		}
	}
	return redacted;
}
