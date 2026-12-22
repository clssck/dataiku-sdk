import { asRecord, } from "./records.js";
import { stableHash, } from "./stable-hash.js";

/**
 * Fingerprint one concrete saved-model incarnation from DSS's immutable
 * creationTag. The project and model id are included so a tag copied from a
 * different model cannot authorize its deletion.
 */
export function savedModelIncarnationHash(
	projectKey: string,
	savedModelId: string,
	savedModelDetails: unknown,
): string | undefined {
	const details = asRecord(savedModelDetails,);
	if (!details || details["id"] !== savedModelId) return undefined;
	const returnedProject = details["projectKey"];
	if (returnedProject !== undefined && returnedProject !== projectKey) return undefined;
	const creationTag = asRecord(details["creationTag"],);
	if (!creationTag) return undefined;
	const lastModifiedOn = creationTag["lastModifiedOn"];
	if (
		!(typeof lastModifiedOn === "number" && Number.isFinite(lastModifiedOn,))
		&& !(typeof lastModifiedOn === "string" && lastModifiedOn.trim().length > 0)
	) return undefined;
	return stableHash({ projectKey, savedModelId, creationTag, },);
}
