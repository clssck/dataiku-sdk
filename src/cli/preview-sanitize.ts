import { isRecord, } from "../utils/records.js";
import {
	isCredentialKey,
	normalizeSecretKey,
	sanitizeSecrets,
	SECRET_REDACTED,
} from "../utils/secret-sanitize.js";

/**
 * Macro parameters and project variables are opaque user-defined values: a
 * credential can live under any key. Keep their JSON shape for review while
 * replacing every non-null leaf before a preview reaches an output sink.
 */
export function sanitizeOpaquePreviewValues<T,>(value: T,): T {
	if (Array.isArray(value,)) {
		return value.map((item,) => sanitizeOpaquePreviewValues(item,),) as T;
	}
	if (isRecord(value,)) {
		const sanitized: Record<string, unknown> = {};
		for (const [key, item,] of Object.entries(value,)) {
			sanitized[key] = sanitizeOpaquePreviewValues(item,);
		}
		return sanitized as T;
	}
	return (value === null || value === undefined ? value : SECRET_REDACTED) as T;
}

const MACRO_PARAMETER_FIELDS = new Set(["params", "adminparams",],);
const PROJECT_VARIABLE_FIELDS = new Set(["standard", "local",],);

function sanitizeNamedOpaqueFields<T,>(value: T, fields: Set<string>,): T {
	if (Array.isArray(value,)) {
		return value.map((item,) => sanitizeNamedOpaqueFields(item, fields,),) as T;
	}
	if (!isRecord(value,)) return value;
	const sanitized: Record<string, unknown> = {};
	for (const [key, item,] of Object.entries(value,)) {
		sanitized[key] = fields.has(normalizeSecretKey(key,))
			? sanitizeOpaquePreviewValues(item,)
			: sanitizeNamedOpaqueFields(item, fields,);
	}
	return sanitized as T;
}

/** Preserve a macro input's envelope while hiding every parameter value. */
export function sanitizeMacroPreviewInput<T,>(value: T,): T {
	return sanitizeNamedOpaqueFields(value, MACRO_PARAMETER_FIELDS,);
}

function sanitizeDomainPreviewEnvelopes<T,>(value: T,): T {
	if (Array.isArray(value,)) {
		return value.map((item,) => sanitizeDomainPreviewEnvelopes(item,),) as T;
	}
	if (!isRecord(value,)) return value;
	const nested = Object.fromEntries(
		Object.entries(value,).map(([key, item,],) => [key, sanitizeDomainPreviewEnvelopes(item,),],),
	);
	if (nested["resource"] === "macro") {
		return sanitizeNamedOpaqueFields(nested, MACRO_PARAMETER_FIELDS,) as T;
	}
	if (nested["resource"] === "variable") {
		return sanitizeNamedOpaqueFields(nested, PROJECT_VARIABLE_FIELDS,) as T;
	}
	return nested as T;
}

/**
 * Shared plan/dry-run output policy: recursively scrub credential-named fields,
 * exact credential values, URL userinfo, and opaque domain payloads.
 */
export function sanitizePreviewResult<T,>(value: T, secrets: readonly string[],): T {
	const generic = sanitizeSecrets(value, {
		sensitiveKeys: {},
		isSensitiveKey: isCredentialKey,
		secrets,
		anyUrlScheme: true,
	},);
	return sanitizeDomainPreviewEnvelopes(generic,);
}
