import { ClientValidationError, } from "./errors.js";
import { redactAnySchemeUrlUserinfo, } from "./utils/secret-sanitize.js";

/**
 * Reject a DSS URL that embeds userinfo (`https://user:password@host`). This
 * validation is shared by online client construction and offline CLI plans so
 * neither path can persist or render embedded credentials. The text pass also
 * recognizes userinfo in a malformed URL; other malformed URLs retain their
 * existing caller-specific failure behavior.
 */
export function assertDataikuUrlHasNoUserinfo(url: string,): void {
	let hasUserinfo = redactAnySchemeUrlUserinfo(url,) !== url;
	try {
		const parsed = new URL(url,);
		hasUserinfo ||= parsed.username !== "" || parsed.password !== "";
	} catch {
		// The text pass above still catches recognizable userinfo in malformed URLs.
	}
	if (!hasUserinfo) return;
	throw new ClientValidationError(
		"Dataiku URL must not contain embedded credentials (userinfo). Authenticate with an API key instead.",
		"validation_failed",
		"Pass the DSS base URL without a username or password.",
		{ urlHasEmbeddedUserinfo: true, },
	);
}
