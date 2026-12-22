/**
 * Shared recursive secret sanitizer for CLI output and error surfaces.
 *
 * Walks any JSON-like value and:
 * - replaces values under sensitive keys (per-domain key table) with `[redacted]`;
 * - replaces exact occurrences of known secret values anywhere in strings;
 * - optionally redacts userinfo embedded in HTTP(S) URL authorities
 *   (`https://user:pass@host/...` -> `https://[redacted]@host/...`).
 *
 * The SDK resource layer forwards values verbatim to DSS over TLS; sanitizing
 * structured output is a CLI presentation concern and must never leak secret
 * material instead. DSS-produced read text that consumers never need secrets
 * from (job logs) is scrubbed at the SDK download via `redactCredentialPairs`.
 */

/** Marker replacing every redacted value or secret occurrence. */
export const SECRET_REDACTED = "[redacted]";

/** Sensitive keys are matched after stripping `-`/`_` and lowercasing. */
export function normalizeSecretKey(key: string,): string {
	return key.replace(/[-_]/g, "",).toLowerCase();
}

export interface SecretSanitizeOptions {
	/**
	 * Per-domain table of sensitive keys (normalized form -> true). Policies
	 * deliberately differ between domains; never merge them.
	 */
	sensitiveKeys: Record<string, true>;
	/**
	 * Optional extra predicate over normalized keys for key families a flat
	 * table cannot express (e.g. the user `secrets` array).
	 */
	isSensitiveKey?: (normalizedKey: string,) => boolean;
	/** Exact secret values to replace everywhere in strings. */
	secrets?: readonly string[];
	/** Also redact userinfo embedded in HTTP(S) URL authorities. */
	redactUrlUserinfo?: boolean;
	/** Redact userinfo of URLs of any scheme (implies `redactUrlUserinfo`). */
	anyUrlScheme?: boolean;
}

/**
 * The ways a secret is spelled inside a JSON string literal: the standard
 * escape (`"` -> `\"`, `\` -> `\\`, control characters) and the ASCII-only
 * escape some servers emit (`\u00e9`, either hex case). A secret echoed in a
 * serialized JSON body appears in one of these, never as the raw text.
 */
function jsonEscapedForms(secret: string,): string[] {
	const standard = JSON.stringify(secret,).slice(1, -1,);
	const asciiOnly = (hexCase: "toLowerCase" | "toUpperCase",): string =>
		standard.replace(
			/[^\u0020-\u007e]/g,
			(char,) => `\\u${char.charCodeAt(0,).toString(16,).padStart(4, "0",)[hexCase]()}`,
		);
	return [...new Set([standard, asciiOnly("toLowerCase",), asciiOnly("toUpperCase",),],),]
		.filter((form,) => form !== secret,);
}

/**
 * Replace every exact occurrence of each secret, and of its JSON-escaped
 * forms, so echoed errors and serialized bodies cannot leak it. Escaped forms
 * go first and become the same marker, which keeps a JSON body valid. Empty
 * secrets are skipped (an empty needle would corrupt every string).
 */
export function replaceSecrets(text: string, secrets: readonly string[],): string {
	let result = text;
	for (const secret of secrets) {
		if (secret !== "" && secret !== undefined && secret !== null) {
			for (const form of jsonEscapedForms(secret,)) {
				result = result.split(form,).join(SECRET_REDACTED,);
			}
			result = result.split(secret,).join(SECRET_REDACTED,);
		}
	}
	return result;
}

/**
 * Redact the userinfo of every HTTP(S) URL in a string. DSS may contain legacy
 * remotes with credentials in the URL, and Git error text can echo them.
 */
export function redactUrlUserinfo(text: string,): string {
	return text.replace(/https?:[\\/]{1,2}[^\s"'<>]+/giu, (url,) => {
		const schemeEnd = url.indexOf(":",) + 1;
		let authorityStart = schemeEnd;
		while (url[authorityStart] === "/" || url[authorityStart] === "\\") authorityStart++;
		const slash = url.slice(authorityStart,).search(/[\\/]/u,);
		const authorityEnd = slash === -1 ? url.length : authorityStart + slash;
		const at = url.lastIndexOf("@", authorityEnd - 1,);
		if (at < authorityStart) return url;
		return `${url.slice(0, authorityStart,)}${SECRET_REDACTED}@${url.slice(at + 1,)}`;
	},);
}

/**
 * Redact the userinfo of every `scheme://user:pass@host` authority, for any
 * RFC 3986 scheme (`postgresql`, `mysql`, `redis`, `ftp`, `jdbc:postgresql`,
 * ...), after the HTTP(S) pass. Only an `@` inside the authority counts, so
 * e-mail addresses and `@` in a path or query are left alone.
 */
export function redactAnySchemeUrlUserinfo(text: string,): string {
	return redactUrlUserinfo(text,).replace(
		/([a-z][a-z0-9+.-]*:\/\/)[^\s"'<>/?#]*@/giu,
		`$1${SECRET_REDACTED}@`,
	);
}

/**
 * Recursively sanitize `value`: strings and object keys lose exact secret
 * occurrences (and URL userinfo when enabled), objects redact values under
 * sensitive keys and recurse, arrays recurse. Non-string scalars pass through
 * unchanged.
 */
export function sanitizeSecrets<T,>(value: T, options: SecretSanitizeOptions,): T {
	const { secrets = [], } = options;
	const stringPass = (text: string,): string => {
		const sanitized = options.anyUrlScheme
			? redactAnySchemeUrlUserinfo(text,)
			: options.redactUrlUserinfo
			? redactUrlUserinfo(text,)
			: text;
		return replaceSecrets(sanitized, secrets,);
	};
	if (typeof value === "string") {
		return stringPass(value,) as T;
	}
	if (Array.isArray(value,)) {
		return value.map((item,) => sanitizeSecrets(item, options,),) as T;
	}
	if (value !== null && typeof value === "object") {
		const sanitized: Record<string, unknown> = {};
		for (const [key, item,] of Object.entries(value,)) {
			const normalizedKey = normalizeSecretKey(key,);
			sanitized[stringPass(key,)] = options.sensitiveKeys[normalizedKey] === true
					|| options.isSensitiveKey?.(normalizedKey,) === true
				? SECRET_REDACTED
				: sanitizeSecrets(item, options,);
		}
		return sanitized as T;
	}
	return value;
}

/** Credential-like key fragments (normalized); values under them are secrets. */
const CREDENTIAL_KEY_FRAGMENTS = [
	"password",
	"passwd",
	"passphrase",
	"secret",
	"token",
	"apikey",
	"accesskey",
	"privatekey",
	"credential",
	"authorization",
] as const;

/** Keys naming how credentials work (`credentialsMode`, `passwordType`), not secrets. */
const CREDENTIAL_SETTING_SUFFIXES = ["mode", "type", "policy",] as const;

/** Credential-like key (normalized fragment match, minus credential settings). */
export function isCredentialKey(key: string,): boolean {
	const normalized = normalizeSecretKey(key,);
	if (CREDENTIAL_SETTING_SUFFIXES.some((suffix,) => normalized.endsWith(suffix,),)) return false;
	return CREDENTIAL_KEY_FRAGMENTS.some((fragment,) => normalized.includes(fragment,),);
}

/** JSON-style `"key": "value"` pair with escape-aware string bodies. */
const JSON_STRING_PAIR = /"((?:[^"\\\n]|\\.)*)"(\s*:\s*)"((?:[^"\\\n]|\\.)*)"/g;

/**
 * Redact the string value of every JSON-style `"key":"value"` pair in free
 * text whose key is credential-like (e.g. the `jobTicketSecret` DSS writes
 * into job logs). Bare `key` fields are not redacted here: in log text they
 * name ordinary identifiers far more often than secrets.
 */
export function redactCredentialPairs(text: string,): string {
	return text.replace(
		JSON_STRING_PAIR,
		(pair, key: string, separator: string, value: string,) =>
			value.length > 0 && isCredentialKey(key,) ? `"${key}"${separator}"${SECRET_REDACTED}"` : pair,
	);
}

/** Credential-named keys that carry a measurement or limit, not a secret (`tokenCount`, `passwordTtl`). */
const MEASUREMENT_KEY_SUFFIXES = [
	"count",
	"total",
	"size",
	"length",
	"limit",
	"ttl",
	"timeout",
	"num",
] as const;

/** `key=value`, `key: value`, `"key":"value"`, `key='a b'` in free text (key may be quoted). */
const CREDENTIAL_ASSIGNMENT =
	/(["']?)([A-Za-z][\w.-]*)\1(\s*[:=]\s*)(\[redacted\]|"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[^\s,;&"'}\])]+)/g;
const AUTHORIZATION_HEADER =
	/(\bauthorization["']?\s*[:=]\s*)(?:(?:bearer|basic|token)\s+)?[^\s"',;]+/gi;
const BEARER_TOKEN = /\b(bearer)\s+[A-Za-z0-9._~+/=-]{8,}/gi;

/**
 * Redact the value of every credential-named assignment in free text, quoted
 * or not (`password=XYZ`, `apiKey: "XYZ"`, `{"token":"XYZ"}`, query strings),
 * `Authorization:` headers, and `Bearer` tokens. Numeric measurements under
 * credential-like names (`tokens_total=5`) and credential settings
 * (`passwordType`) are kept. A value that is already the redaction marker is
 * left as is, so the pass is idempotent.
 */
export function redactCredentialAssignments(text: string,): string {
	return text
		.replace(AUTHORIZATION_HEADER, `$1${SECRET_REDACTED}`,)
		.replace(BEARER_TOKEN, `$1 ${SECRET_REDACTED}`,)
		.replace(
			CREDENTIAL_ASSIGNMENT,
			(match, quote: string, key: string, separator: string, value: string,) => {
				if (value === SECRET_REDACTED || value === `"${SECRET_REDACTED}"`) return match;
				if (!isCredentialKey(key,)) return match;
				const normalized = normalizeSecretKey(key,);
				if (MEASUREMENT_KEY_SUFFIXES.some((suffix,) => normalized.endsWith(suffix,),)) return match;
				const valueQuote = value[0] === '"' || value[0] === "'" ? value[0] : "";
				if (valueQuote !== "" && value.length === 2) return match;
				return `${quote}${key}${quote}${separator}${valueQuote}${SECRET_REDACTED}${valueQuote}`;
			},
		);
}

/**
 * One line of platform log text: credential assignments and headers, then URL
 * userinfo of any scheme. Ordinary text passes through unchanged.
 */
export function redactLogText(text: string,): string {
	return redactAnySchemeUrlUserinfo(redactCredentialAssignments(redactCredentialPairs(text,),),);
}

/**
 * Every string value under a credential-like key (any depth), plus bare
 * `key` fields such as `authRealm.key`. Collected from a command's own JSON
 * input so that DSS error text echoing the payload can be scrubbed; error
 * redaction only, so the broad key match errs toward hiding.
 */
export function credentialValues(value: unknown,): string[] {
	const found: string[] = [];
	const visit = (node: unknown, sensitive: boolean,): void => {
		if (typeof node === "string") {
			if (sensitive && node.length > 0) found.push(node,);
			return;
		}
		if (Array.isArray(node,)) {
			for (const item of node) visit(item, sensitive,);
			return;
		}
		if (node === null || typeof node !== "object") return;
		for (const [key, item,] of Object.entries(node,)) {
			visit(item, sensitive || isCredentialKey(key,) || normalizeSecretKey(key,) === "key",);
		}
	};
	visit(value, false,);
	return found;
}

/**
 * Scrub secret material from an error's message, stack, and string body.
 * `DataikuError.message` is built at construction, so all three carriers need
 * the same string pass as output values.
 */
export function sanitizeErrorSecrets(
	error: unknown,
	options: SecretSanitizeOptions,
): unknown {
	if (!(error instanceof Error)) return error;
	const stringPass = (text: string,): string => {
		const sanitized = options.redactUrlUserinfo ? redactUrlUserinfo(text,) : text;
		return replaceSecrets(sanitized, options.secrets ?? [],);
	};
	error.message = stringPass(error.message,);
	if (typeof error.stack === "string") {
		error.stack = stringPass(error.stack,);
	}
	const errorWithBody = error as Error & { body?: unknown; };
	if (typeof errorWithBody.body === "string") {
		errorWithBody.body = stringPass(errorWithBody.body,);
	}
	return error;
}
