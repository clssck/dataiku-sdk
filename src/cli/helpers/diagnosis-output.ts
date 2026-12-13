import { isRecord, } from "../../utils/records.js";
import {
	isCredentialKey,
	redactLogText,
	replaceSecrets,
	SECRET_REDACTED,
} from "../../utils/secret-sanitize.js";

// An exception can echo DSS's private run directory, even on a single line.
// Allow spaces within a component, but never consume a preceding URL or a separate path.
const RUNNER_SCRIPT =
	/(^|[\s("'=:[`])(?:[A-Za-z]:|\\)?(?:[/\\][^/\\\r\n"'<>:;]+(?<!\s))*?[/\\]scenarios[/\\][^\r\n"'<>]+?[/\\]script\.py\b/g;

export function diagnosticText(value: string, secrets: readonly string[],) {
	const text = redactLogText(replaceSecrets(value, secrets,),);
	return text.includes("script.py",) ? text.replace(RUNNER_SCRIPT, `$1${SECRET_REDACTED}`,) : text;
}

/** Scrub the entire compact report, including names and warning text outside `failure`. */
export function reviewedDiagnosis<T,>(report: T, secrets: readonly string[],): T {
	const scrub = (value: unknown, depth: number, inPayload: boolean,): unknown => {
		if (typeof value === "string") return diagnosticText(value, secrets,);
		if (depth > 24) return "[omitted: depth limit]";
		if (Array.isArray(value,)) return value.map((item,) => scrub(item, depth + 1, inPayload,),);
		if (!isRecord(value,)) return value;
		return Object.fromEntries(
			Object.entries(value,).map(([key, member,],) => [
				replaceSecrets(key, secrets,),
				inPayload && isCredentialKey(key,)
					? SECRET_REDACTED
					: scrub(member, depth + 1, inPayload || key === "payload",),
			],),
		);
	};
	return scrub(report, 0, false,) as T;
}
