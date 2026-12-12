import { ClientValidationError, } from "../errors.js";
import { BaseResource, requireArrayResponse, requireObject, requirePathSegment, } from "./base.js";

/**
 * Object types a global tag category can apply to (DSS 15 REST docs, "Create
 * category"). DSS adds types across releases, so other strings pass through.
 */
export type GlobalTagAppliesTo =
	| "PROJECT"
	| "DATASET"
	| "RECIPE"
	| "MANAGED_FOLDER"
	| "FLOW_ZONE"
	| "SAVED_MODEL"
	| "ANALYSIS"
	| "SQL_NOTEBOOK"
	| "JUPYTER_NOTEBOOK"
	| "ARTICLE"
	| "LAMBDA_SERVICE"
	| "SCENARIO"
	| "DASHBOARD"
	| "INSIGHT"
	| "WEB_APP"
	| "REPORT"
	| "STREAMING_ENDPOINT"
	| "STATISTICS_WORKSHEET"
	| "PROMPT_STUDIO"
	| "SEMANTIC_MODEL"
	| "AGENT_TOOL"
	| "AGENT_SKILL"
	| "AGENT_REVIEW"
	| "DATA_COLLECTION"
	| "ENTERPRISE_ASSET_COLLECTION"
	| "ENTERPRISE_PROMPT"
	| "ENTERPRISE_PROJECT"
	| "ENTERPRISE_PROMPT_TEMPLATE"
	| "ENTERPRISE_CODE_SAMPLE"
	| (string & {});

/** A tag of a global tag category. DSS assigns a random color when none is given. */
export interface GlobalTag extends Record<string, unknown> {
	name?: string;
	color?: string;
}

/** A global tag category as returned by the admin endpoints. */
export interface GlobalTagCategory extends Record<string, unknown> {
	name?: string;
	globalTags?: GlobalTag[];
	appliesTo?: GlobalTagAppliesTo[];
}

/** Body of `POST /admin/global-tag-categories`; omitted `appliesTo` applies to every type. */
export interface GlobalTagCategoryCreateRequest extends Record<string, unknown> {
	name: string;
	globalTags?: GlobalTag[];
	appliesTo?: GlobalTagAppliesTo[];
}

/**
 * Body of the category PUT. A `name` different from the path renames the
 * category; omitted `globalTags`/`appliesTo` stay unchanged, supplied ones
 * overwrite the existing values.
 */
export interface GlobalTagCategoryUpdateRequest extends Record<string, unknown> {
	name?: string;
	globalTags?: GlobalTag[];
	appliesTo?: GlobalTagAppliesTo[];
}

/** Body of `POST .../{categoryName}/tags`. */
export interface GlobalTagCreateRequest extends Record<string, unknown> {
	name: string;
	color?: string;
}

/** Body of the tag PUT. A different `name` renames the tag; an omitted `color` is kept. */
export interface GlobalTagUpdateRequest extends Record<string, unknown> {
	name?: string;
	color?: string;
}

/**
 * How DSS updates objects that carry the deleted tags: `KEEP` (DSS default)
 * leaves them as plain tags, `REMOVE` strips them, `REASSIGN` merges them into
 * `reassignTo`.
 */
export const GLOBAL_TAG_DELETION_MODES = ["KEEP", "REMOVE", "REASSIGN",] as const;
export type GlobalTagDeletionMode = typeof GLOBAL_TAG_DELETION_MODES[number];

export interface GlobalTagDeleteOptions {
	/** Omitted: DSS applies its default (`KEEP`). */
	deletionMode?: GlobalTagDeletionMode;
	/** Required with, and only with, `deletionMode: "REASSIGN"`: the category or tag to merge into. */
	reassignTo?: string;
}

/** Collection route of the global tag categories (list, create). */
export const GLOBAL_TAG_CATEGORIES_PATH = "/public/api/admin/global-tag-categories";

/** `/public/api/admin/global-tag-categories/{categoryName}`, validated and encoded. */
export function globalTagCategoryEndpoint(categoryName: unknown,): string {
	return `${GLOBAL_TAG_CATEGORIES_PATH}/${
		encodeURIComponent(requirePathSegment(categoryName, "categoryName",),)
	}`;
}

/** `.../{categoryName}/tags`: the collection route (tag create); never a tag item. */
export function globalTagTagsEndpoint(categoryName: unknown,): string {
	return `${globalTagCategoryEndpoint(categoryName,)}/tags`;
}

/** `.../{categoryName}/tags/{tagName}`; `tagName` is required, so a missing one can never reach the collection. */
export function globalTagEndpoint(categoryName: unknown, tagName: unknown,): string {
	return `${globalTagTagsEndpoint(categoryName,)}/${
		encodeURIComponent(requirePathSegment(tagName, "tagName",),)
	}`;
}

/**
 * Query suffix of the category/tag DELETE. The DSS 15 page renders both
 * routes without their path names (`/admin/global-tag-categories/{?deletionMode}{?reassignTo}`
 * and `/admin/global-tag-categories/tags/{?...}`), but files them under the
 * `{categoryName}` and `{categoryName}/tags/{tagName}` resources; its example
 * `?deletionMode=?reassignTo=` is not a valid query either. A category cannot
 * be reassigned into itself (`deletedName`).
 */
export function globalTagDeleteQuery(
	options: GlobalTagDeleteOptions | undefined,
	deletedName: string,
	kind: "category" | "tag",
): string {
	if (options === undefined) return "";
	requireObject(options, "delete options",);
	const { deletionMode, reassignTo, } = options;
	if (
		deletionMode !== undefined
		&& !(GLOBAL_TAG_DELETION_MODES as readonly unknown[]).includes(deletionMode,)
	) {
		throw new ClientValidationError(
			`deletionMode must be one of ${GLOBAL_TAG_DELETION_MODES.join(", ",)}; got ${
				JSON.stringify(deletionMode,)
			}.`,
			"invalid_flag_value",
		);
	}
	if (deletionMode === "REASSIGN") {
		if (typeof reassignTo !== "string" || reassignTo.trim().length === 0) {
			throw new ClientValidationError(
				`deletionMode REASSIGN requires reassignTo: the ${kind} to merge the deleted ${kind} into.`,
				"invalid_flag_value",
			);
		}
		if (kind === "category" && reassignTo === deletedName) {
			throw new ClientValidationError(
				`reassignTo must name another category than the deleted category ${
					JSON.stringify(deletedName,)
				}.`,
				"invalid_flag_value",
			);
		}
	} else if (reassignTo !== undefined) {
		throw new ClientValidationError(
			"reassignTo is only valid with deletionMode REASSIGN.",
			"invalid_flag_value",
		);
	}
	const params: string[] = [];
	if (deletionMode !== undefined) params.push(`deletionMode=${encodeURIComponent(deletionMode,)}`,);
	if (reassignTo !== undefined) params.push(`reassignTo=${encodeURIComponent(reassignTo,)}`,);
	return params.length > 0 ? `?${params.join("&",)}` : "";
}

function validateName(record: Record<string, unknown>, method: string, required: boolean,): void {
	if (record.name === undefined && !required) return;
	if (typeof record.name !== "string" || record.name.trim().length === 0) {
		throw new ClientValidationError(`${method}: body.name must be a non-empty string.`,);
	}
	// The name becomes a path segment of every later get/update/delete.
	requirePathSegment(record.name, `${method}: body.name`,);
}

function validateTag(tag: unknown, method: string, required: boolean,): Record<string, unknown> {
	const record = requireObject(tag, `${method} tag`,);
	validateName(record, method, required,);
	if (record.color !== undefined && typeof record.color !== "string") {
		throw new ClientValidationError(`${method}: color must be a string such as "#0f6d82".`,);
	}
	return record;
}

function validateCategory(
	body: unknown,
	method: string,
	required: boolean,
): Record<string, unknown> {
	const record = requireObject(body, `${method} body`,);
	validateName(record, method, required,);
	if (record.globalTags !== undefined) {
		if (!Array.isArray(record.globalTags,)) {
			throw new ClientValidationError(`${method}: globalTags must be an array of tags.`,);
		}
		for (const tag of record.globalTags) validateTag(tag, method, true,);
	}
	if (
		record.appliesTo !== undefined
		&& (!Array.isArray(record.appliesTo,)
			|| record.appliesTo.some((type,) => typeof type !== "string" || type.trim().length === 0,))
	) {
		throw new ClientValidationError(
			`${method}: appliesTo must be an array of object types such as "PROJECT".`,
		);
	}
	return record;
}

function requireNonEmptyBody(record: Record<string, unknown>, method: string,): void {
	if (Object.keys(record,).length === 0) {
		throw new ClientValidationError(`${method}: body must set at least one property.`,);
	}
}

function requireNonEmptyPayload(
	record: Record<string, unknown>,
	method: string,
): Record<string, unknown> {
	requireNonEmptyBody(record, method,);
	return record;
}

/** Validated body of `POST /admin/global-tag-categories`. */
export function globalTagCategoryCreatePayload(body: unknown,): Record<string, unknown> {
	return validateCategory(body, "globalTags.createCategory", true,);
}

/** Validated body of the category PUT: at least one property, `name` optional. */
export function globalTagCategoryUpdatePayload(body: unknown,): Record<string, unknown> {
	return requireNonEmptyPayload(
		validateCategory(body, "globalTags.updateCategory", false,),
		"globalTags.updateCategory",
	);
}

/** Validated body of `POST .../{categoryName}/tags`. */
export function globalTagCreatePayload(body: unknown,): Record<string, unknown> {
	return validateTag(body, "globalTags.createTag", true,);
}

/** Validated body of the tag PUT: at least one property, `name` optional. */
export function globalTagUpdatePayload(body: unknown,): Record<string, unknown> {
	return requireNonEmptyPayload(
		validateTag(body, "globalTags.updateTag", false,),
		"globalTags.updateTag",
	);
}

/** Result of a category/tag delete: the deleted name plus the mode that was sent. */
export interface GlobalTagDeleteResult {
	deleted: string;
	deletionMode?: GlobalTagDeletionMode;
	reassignTo?: string;
}

function deleteEcho(
	options: GlobalTagDeleteOptions | undefined,
): Omit<GlobalTagDeleteResult, "deleted"> {
	return {
		...(options?.deletionMode !== undefined ? { deletionMode: options.deletionMode, } : {}),
		...(options?.reassignTo !== undefined ? { reassignTo: options.reassignTo, } : {}),
	};
}

/** Global tag categories and their tags (DSS administration; Admin required). */
export class GlobalTagsResource extends BaseResource {
	/** List every global tag category with its tags. */
	async listCategories(): Promise<GlobalTagCategory[]> {
		const raw = await this.client.get(GLOBAL_TAG_CATEGORIES_PATH,);
		return requireArrayResponse<GlobalTagCategory>(raw, "globalTags.listCategories",);
	}

	/** Get one global tag category. */
	async getCategory(categoryName: string,): Promise<GlobalTagCategory> {
		return this.client.get<GlobalTagCategory>(globalTagCategoryEndpoint(categoryName,),);
	}

	/** Create a global tag category; DSS echoes the category with assigned colors. */
	async createCategory(body: GlobalTagCategoryCreateRequest,): Promise<GlobalTagCategory> {
		return this.client.post<GlobalTagCategory>(
			GLOBAL_TAG_CATEGORIES_PATH,
			globalTagCategoryCreatePayload(body,),
		);
	}

	/** Update (or rename) a global tag category. */
	async updateCategory(
		categoryName: string,
		body: GlobalTagCategoryUpdateRequest,
	): Promise<GlobalTagCategory | undefined> {
		const path = globalTagCategoryEndpoint(categoryName,);
		return this.client.put<GlobalTagCategory | undefined>(
			path,
			globalTagCategoryUpdatePayload(body,),
		);
	}

	/** Delete a global tag category; `options` decide what happens to tagged objects. */
	async deleteCategory(
		categoryName: string,
		options?: GlobalTagDeleteOptions,
	): Promise<GlobalTagDeleteResult> {
		const path = globalTagCategoryEndpoint(categoryName,);
		await this.client.del(`${path}${globalTagDeleteQuery(options, categoryName, "category",)}`,);
		return { deleted: categoryName, ...deleteEcho(options,), };
	}

	/** Add a tag to a global tag category; DSS assigns a random color when none is given. */
	async createTag(categoryName: string, body: GlobalTagCreateRequest,): Promise<GlobalTag> {
		const path = globalTagTagsEndpoint(categoryName,);
		return this.client.post<GlobalTag>(path, globalTagCreatePayload(body,),);
	}

	/** Get one tag of a global tag category. */
	async getTag(categoryName: string, tagName: string,): Promise<GlobalTag> {
		return this.client.get<GlobalTag>(globalTagEndpoint(categoryName, tagName,),);
	}

	/** Update (or rename) a tag of a global tag category. */
	async updateTag(
		categoryName: string,
		tagName: string,
		body: GlobalTagUpdateRequest,
	): Promise<GlobalTag | undefined> {
		const path = globalTagEndpoint(categoryName, tagName,);
		return this.client.put<GlobalTag | undefined>(path, globalTagUpdatePayload(body,),);
	}

	/** Delete a tag from a global tag category; `options` decide what happens to tagged objects. */
	async deleteTag(
		categoryName: string,
		tagName: string,
		options?: GlobalTagDeleteOptions,
	): Promise<GlobalTagDeleteResult & { category: string; }> {
		const path = globalTagEndpoint(categoryName, tagName,);
		await this.client.del(`${path}${globalTagDeleteQuery(options, tagName, "tag",)}`,);
		return { deleted: tagName, category: categoryName, ...deleteEcho(options,), };
	}
}
