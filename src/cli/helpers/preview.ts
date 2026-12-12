import type { DataikuClient, } from "../../client.js";
import { requirePathSegment, } from "../../resources/base.js";

/**
 * Project key a `--dry-run` preview names. The preview must refuse what the SDK
 * path builder refuses, so the explicit key, or else the configured default, is
 * checked as a path segment. No resolvable key is left for apply to report.
 */
export function requirePreviewProjectKey(
	client: DataikuClient,
	projectKey: string | undefined,
): void {
	let previewKey = projectKey;
	if (previewKey === undefined) {
		try {
			previewKey = client.resolveProjectKey();
		} catch {
			// No project key resolvable: apply reports it.
		}
	}
	if (previewKey !== undefined) requirePathSegment(previewKey, "projectKey",);
}
