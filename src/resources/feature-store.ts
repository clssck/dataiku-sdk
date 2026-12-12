import type { FeatureGroup, } from "../schemas.js";
import { FeatureGroupArraySchema, } from "../schemas.js";
import { BaseResource, requireArrayResponse, } from "./base.js";

/**
 * The Feature Store. DSS serves it at `/public/api/feature-store/...`, like
 * every other public REST route. The REST reference prints the base as
 * `/publicapi/feature-store/feature-groups`; that path answers 404 (checked on
 * DSS 15.0.1), and the official Python client calls
 * `/feature-store/feature-groups` under `/public/api`.
 */
export class FeatureStoreResource extends BaseResource {
	/**
	 * Feature groups the caller can read (at least read permission on the
	 * dataset), across all projects. Instance-wide read: no project key.
	 */
	async listFeatureGroups(): Promise<FeatureGroup[]> {
		const raw = await this.client.get("/public/api/feature-store/feature-groups",);
		return this.client.safeParse(
			FeatureGroupArraySchema,
			requireArrayResponse(raw, "featureStore.listFeatureGroups",),
			"featureStore.listFeatureGroups",
		);
	}
}
