import { ClientValidationError, unexpectedResponseError, } from "../errors.js";
import type { InsightDetails, InsightSummary, } from "../schemas.js";
import { InsightDetailsSchema, InsightSummaryArraySchema, } from "../schemas.js";
import { deepMerge, } from "../utils/deep-merge.js";
import { isRecord, } from "../utils/records.js";
import { BaseResource, } from "./base.js";

/** Minimal chart insight params DSS completes into a full chart definition (verified on DSS 15). */
export const CHART_INSIGHT_PARAMS_EXAMPLE = {
	datasetSmartName: "orders",
	refreshableSelection: { selection: { samplingMethod: "FULL", partitionSelectionMethod: "ALL", }, },
	def: {
		type: "grouped_columns",
		variant: "normal",
		genericDimension0: [{ column: "region", type: "ALPHANUM", },],
		genericMeasures: [{ column: "amount", function: "SUM", type: "NUMERICAL", },],
	},
};

/**
 * DSS saves a chart insight whatever its params hold: without a dataset or a
 * `def.type` it stores a chart that cannot render. Reject those before any
 * request; DSS fills every other `def` field with its defaults.
 */
export function validateChartInsightPrototype(prototype: Record<string, unknown>,): void {
	if (prototype.type !== "chart") return;
	const params = prototype.params;
	const def = isRecord(params,) ? params.def : undefined;
	const dataset = isRecord(params,) ? params.datasetSmartName : undefined;
	if (
		typeof dataset === "string" && dataset.trim() !== "" && isRecord(def,)
		&& typeof def.type === "string" && def.type.trim() !== ""
	) {
		return;
	}
	throw new ClientValidationError(
		"A chart insight needs params.datasetSmartName and a params.def object with a type.",
		"validation_failed",
		`Minimal chart params; DSS fills every other def field: ${
			JSON.stringify(CHART_INSIGHT_PARAMS_EXAMPLE,)
		}`,
	);
}

export interface InsightCreateOptions {
	name?: string;
	type?: string;
	listed?: boolean;
	params?: Record<string, unknown>;
	data?: Record<string, unknown>;
	contentType?: string;
	/** Base64-encoded file bytes: DSS base64-decodes this field before storing a static-file insight. */
	payload?: string;
	projectKey?: string;
}

export interface InsightUpdateOptions {
	name?: string;
	listed?: boolean;
	params?: Record<string, unknown>;
	data?: Record<string, unknown>;
	contentType?: string;
	/** Base64-encoded file bytes: DSS base64-decodes this field before storing a static-file insight. */
	payload?: string;
	projectKey?: string;
}

function hasCreateShape(data: Record<string, unknown>,): boolean {
	return typeof data.name === "string" && typeof data.type === "string";
}

function applyInsightFields(
	base: Record<string, unknown>,
	fields: Pick<InsightCreateOptions, "name" | "type" | "listed" | "params">,
): Record<string, unknown> {
	const next = { ...base, };
	if (fields.name !== undefined) next.name = fields.name;
	if (fields.type !== undefined) next.type = fields.type;
	if (fields.listed !== undefined) next.listed = fields.listed;
	if (fields.params !== undefined) {
		const currentParams = next.params;
		next.params = currentParams && typeof currentParams === "object" && !Array.isArray(currentParams,)
			? deepMerge(currentParams as Record<string, unknown>, fields.params,)
			: fields.params;
	}
	return next;
}

export class InsightsResource extends BaseResource {
	async list(projectKey?: string,): Promise<InsightSummary[]> {
		const raw = await this.client.get(
			`/public/api/projects/${this.enc(projectKey,)}/insights/`,
		);
		return this.client.safeParse(InsightSummaryArraySchema, raw, "insights.list",);
	}

	async get(insightId: string, projectKey?: string,): Promise<InsightDetails> {
		const raw = await this.client.get(
			`/public/api/projects/${this.enc(projectKey,)}/insights/${encodeURIComponent(insightId,)}/`,
		);
		return this.client.safeParse(InsightDetailsSchema, raw, "insights.get",);
	}

	async create(opts: InsightCreateOptions,): Promise<InsightDetails> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const prototype = applyInsightFields(opts.data ?? {}, opts,);
		if (!hasCreateShape(prototype,)) {
			throw new ClientValidationError(
				"Insight create requires name and type, either as options or in data.",
				"validation_failed",
			);
		}
		validateChartInsightPrototype(prototype,);
		if (prototype.projectKey === undefined) prototype.projectKey = pk;
		const created = await this.client.post<{ id: string; }>(
			`/public/api/projects/${encodeURIComponent(pk,)}/insights/`,
			{
				insightPrototype: prototype,
				...(opts.contentType !== undefined ? { contentType: opts.contentType, } : {}),
				...(opts.payload !== undefined ? { payload: opts.payload, } : {}),
			},
		);
		if (typeof created.id !== "string" || created.id.length === 0) {
			throw unexpectedResponseError("Insight create response did not include an id.",);
		}
		return this.get(created.id, pk,);
	}

	async update(insightId: string, opts: InsightUpdateOptions,): Promise<InsightDetails> {
		const current = await this.get(insightId, opts.projectKey,);
		const next = applyInsightFields(
			deepMerge(current, opts.data ?? {},),
			opts,
		);
		const pk = this.resolveProjectKey(opts.projectKey,);
		await this.client.post(
			`/public/api/projects/${encodeURIComponent(pk,)}/insights/${encodeURIComponent(insightId,)}/`,
			{
				insight: next,
				...(opts.contentType !== undefined ? { contentType: opts.contentType, } : {}),
				...(opts.payload !== undefined ? { payload: opts.payload, } : {}),
			},
		);
		return this.get(insightId, pk,);
	}

	async delete(insightId: string, projectKey?: string,): Promise<void> {
		await this.client.del(
			`/public/api/projects/${this.enc(projectKey,)}/insights/${encodeURIComponent(insightId,)}/`,
		);
	}
}
