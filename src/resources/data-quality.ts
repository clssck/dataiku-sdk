import { isDeepStrictEqual, } from "node:util";
import { DataikuError, unexpectedResponseError, } from "../errors.js";
import type {
	DataQualityComputeResult,
	DataQualityCurrentStatus,
	DataQualityProjectStatus,
	DataQualityRule,
	DataQualityRuleResult,
	DataQualityRules,
	DataQualityStatus,
	DataQualityStatusByPartition,
	DataQualityTimeline,
	FutureWaitResult,
} from "../schemas.js";
import {
	DataQualityComputeResultSchema,
	DataQualityCurrentStatusSchema,
	DataQualityProjectStatusSchema,
	DataQualityRuleArraySchema,
	DataQualityRuleResultArraySchema,
	DataQualityRuleSchema,
	DataQualityRulesSchema,
	DataQualityStatusByPartitionSchema,
	DataQualityStatusSchema,
	DataQualityTimelineSchema,
} from "../schemas.js";
import { deepMerge, } from "../utils/deep-merge.js";
import { BaseResource, requirePathSegment, } from "./base.js";
import { validateDataQualityRule, } from "./data-quality-rule-types.js";

export interface DataQualityProjectOptions {
	projectKey?: string;
}

export interface DataQualityPartitionOptions extends DataQualityProjectOptions {
	partition?: string;
}

export interface DataQualityStatusByPartitionOptions extends DataQualityProjectOptions {
	includeAllPartitions?: boolean;
}

export interface DataQualityHistoryOptions extends DataQualityPartitionOptions {
	minTimestamp?: number;
	maxTimestamp?: number;
	resultsPerPage?: number;
	page?: number;
	ruleId?: string;
}

export interface DataQualityRuleCreateOptions extends DataQualityProjectOptions {
	config: Record<string, unknown>;
}

export interface DataQualityRuleUpdateOptions extends DataQualityProjectOptions {
	data: Record<string, unknown>;
}

export interface DataQualityComputeOptions extends DataQualityPartitionOptions {
	ruleId?: string;
}

export interface DataQualityComputeAndWaitOptions extends DataQualityComputeOptions {
	pollIntervalMs?: number;
	timeoutMs?: number;
}

export interface DataQualityProjectStatusOptions extends DataQualityProjectOptions {
	onlyMonitored?: boolean;
}

export interface DataQualityProjectTimelineOptions extends DataQualityProjectOptions {
	minTimestamp?: number;
	maxTimestamp?: number;
}

function dataQualityPath(projectKey: string, datasetName: string,): string {
	const pk = requirePathSegment(projectKey, "projectKey",);
	const dataset = requirePathSegment(datasetName, "datasetName",);
	return `/public/api/projects/${encodeURIComponent(pk,)}/datasets/${
		encodeURIComponent(dataset,)
	}/data-quality`;
}

function addQuery(
	params: URLSearchParams,
	name: string,
	value: string | number | boolean | undefined,
): void {
	if (value !== undefined) params.set(name, String(value,),);
}

function queryString(params: URLSearchParams,): string {
	const raw = params.toString();
	return raw ? `?${raw}` : "";
}

function partitionValue(partition: string | undefined,): string {
	return partition && partition.trim().length > 0 ? partition : "NP";
}

function projectPath(projectKey: string,): string {
	return `/public/api/projects/${encodeURIComponent(projectKey,)}/data-quality`;
}

/**
 * DSS reports an unknown rule `type` (or a field of the wrong JSON shape) as
 * "Could not parse a DataQualityRule ... unknown type ... possible type values
 * are: external, valueSet, numericRange", which names only its legacy check
 * types. A rule of a kind whose id DSS derives (numericRange, valueSet, python)
 * created without an explicit id collides with the previous one.
 */
async function withRuleWriteHint<T,>(write: () => Promise<T>,): Promise<T> {
	try {
		return await write();
	} catch (error) {
		if (error instanceof DataikuError && error.status === 400) {
			if (error.body.includes("Could not parse a DataQualityRule",)) {
				error.retryHint =
					"DSS could not parse the rule JSON: its type is not a DSS data quality rule type or a field has the wrong JSON shape (DSS's own message lists only its legacy types). Run `dss data-quality list-rule-types` for valid types, required fields, and examples.";
			} else if (error.body.includes("A rule with the provided id already exists",)) {
				error.retryHint =
					'Rule ids are unique per dataset. numericRange, valueSet, and python rules without an explicit id get an id derived from their kind or metric, so a second one collides: set a unique "id" in the rule JSON.';
			}
		}
		throw error;
	}
}

export class DataQualityResource extends BaseResource {
	async rules(datasetName: string, projectKey?: string,): Promise<DataQualityRules> {
		const pk = this.resolveProjectKey(projectKey,);
		const raw = await this.client.get(`${dataQualityPath(pk, datasetName,)}/rules`,);
		return this.client.safeParse(DataQualityRulesSchema, raw, "dataQuality.rules",);
	}

	async listRules(datasetName: string, projectKey?: string,): Promise<DataQualityRule[]> {
		const rules = await this.rules(datasetName, projectKey,);
		return this.client.safeParse(DataQualityRuleArraySchema, rules.checks, "dataQuality.listRules",);
	}

	async createRule(
		datasetName: string,
		opts: DataQualityRuleCreateOptions,
	): Promise<DataQualityRule> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const path = `${dataQualityPath(pk, datasetName,)}/rules`;
		validateDataQualityRule(opts.config,);
		const raw = await withRuleWriteHint(() => this.client.post(path, opts.config,),);
		if (raw && typeof raw === "object" && !("id" in raw && typeof raw.id === "string")) {
			// numericRange, valueSet, and python rules created without an id get a
			// server-derived id that the create response omits: read the stored rule back.
			const stored = (await this.listRules(datasetName, pk,)).filter((rule,) => {
				const { id: _id, ...fields } = rule;
				return isDeepStrictEqual(fields, raw,);
			},);
			if (stored.length === 1) return stored[0];
		}
		return this.client.safeParse(DataQualityRuleSchema, raw, "dataQuality.createRule",);
	}

	async updateRule(
		datasetName: string,
		ruleId: string,
		opts: DataQualityRuleUpdateOptions,
	): Promise<DataQualityRule> {
		const current = await this.getRule(datasetName, ruleId, opts.projectKey,);
		const next = deepMerge(
			current,
			opts.data,
		);
		validateDataQualityRule(next,);
		const pk = this.resolveProjectKey(opts.projectKey,);
		await withRuleWriteHint(() =>
			this.client.putVoid(
				`${dataQualityPath(pk, datasetName,)}/rules/${encodeURIComponent(ruleId,)}`,
				next,
			),
		);
		// DSS drops fields and enum values it does not know and fills defaults:
		// return the stored rule, not the merged request body.
		return this.getRule(datasetName, typeof next.id === "string" ? next.id : ruleId, pk,);
	}

	async deleteRule(datasetName: string, ruleId: string, projectKey?: string,): Promise<void> {
		const pk = this.resolveProjectKey(projectKey,);
		const params = new URLSearchParams();
		params.set("ruleId", ruleId,);
		await this.client.del(
			`${dataQualityPath(pk, datasetName,)}/rules/${encodeURIComponent(ruleId,)}${
				queryString(params,)
			}`,
		);
	}

	async getRule(
		datasetName: string,
		ruleId: string,
		projectKey?: string,
	): Promise<DataQualityRule> {
		const rules = await this.listRules(datasetName, projectKey,);
		const rule = rules.find((candidate,) => candidate.id === ruleId,);
		if (!rule) {
			throw new DataikuError(
				404,
				"Not Found",
				JSON.stringify({ message: `Data quality rule not found: ${ruleId}`, },),
			);
		}
		return rule;
	}

	async status(datasetName: string, projectKey?: string,): Promise<DataQualityStatus> {
		const pk = this.resolveProjectKey(projectKey,);
		const raw = await this.client.get(
			`${dataQualityPath(pk, datasetName,)}/status-by-partition`,
		);
		return this.client.safeParse(DataQualityStatusSchema, raw, "dataQuality.status",);
	}

	/**
	 * Current data quality status of a dataset (`GET .../data-quality/status`):
	 * a bare JSON string, documented as `OK`, `WARNING`, `ERROR` or `EMPTY`
	 * (the worst last-computed partition for a partitioned dataset). A non-string
	 * answer is rejected as an unexpected response; a string outside the
	 * documented values is returned with a validation warning.
	 * DSS answers 404 when the dataset has no computed status (and for an unknown
	 * dataset); {@link status} keeps the earlier per-partition summary behaviour.
	 */
	async currentStatus(datasetName: string, projectKey?: string,): Promise<DataQualityCurrentStatus> {
		const pk = this.resolveProjectKey(projectKey,);
		const raw = await this.client.get(`${dataQualityPath(pk, datasetName,)}/status`,);
		if (typeof raw !== "string") {
			throw unexpectedResponseError("dataQuality.currentStatus: DSS did not return a status string.",);
		}
		return this.client.safeParse(DataQualityCurrentStatusSchema, raw, "dataQuality.currentStatus",);
	}

	async statusByPartition(
		datasetName: string,
		opts: DataQualityStatusByPartitionOptions = {},
	): Promise<DataQualityStatusByPartition> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const params = new URLSearchParams();
		addQuery(params, "includeAllPartitions", opts.includeAllPartitions,);
		const raw = await this.client.get(
			`${dataQualityPath(pk, datasetName,)}/status-by-partition${queryString(params,)}`,
		);
		return this.client.safeParse(
			DataQualityStatusByPartitionSchema,
			raw,
			"dataQuality.statusByPartition",
		);
	}

	async lastResults(
		datasetName: string,
		opts: DataQualityHistoryOptions = {},
	): Promise<DataQualityRuleResult[]> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const params = new URLSearchParams();
		addQuery(params, "partition", partitionValue(opts.partition,),);
		addQuery(params, "ruleId", opts.ruleId,);
		const raw = await this.client.get(
			`${dataQualityPath(pk, datasetName,)}/last-rules-result${queryString(params,)}`,
		);
		return this.client.safeParse(DataQualityRuleResultArraySchema, raw, "dataQuality.lastResults",);
	}

	async history(
		datasetName: string,
		opts: DataQualityHistoryOptions = {},
	): Promise<DataQualityRuleResult[]> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const params = new URLSearchParams();
		addQuery(params, "minTimestamp", opts.minTimestamp,);
		addQuery(params, "maxTimestamp", opts.maxTimestamp,);
		addQuery(params, "resultsPerPage", opts.resultsPerPage,);
		addQuery(params, "page", opts.page,);
		addQuery(params, "ruleId", opts.ruleId,);
		const raw = await this.client.get(
			`${dataQualityPath(pk, datasetName,)}/rules-history${queryString(params,)}`,
		);
		return this.client.safeParse(DataQualityRuleResultArraySchema, raw, "dataQuality.history",);
	}

	async computeRules(
		datasetName: string,
		opts: DataQualityComputeOptions = {},
	): Promise<DataQualityComputeResult> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const params = new URLSearchParams();
		addQuery(params, "partition", partitionValue(opts.partition,),);
		addQuery(params, "ruleId", opts.ruleId,);
		const raw = await this.client.post(
			`${dataQualityPath(pk, datasetName,)}/actions/compute-rules${queryString(params,)}`,
		);
		return this.client.safeParse(DataQualityComputeResultSchema, raw, "dataQuality.computeRules",);
	}

	async computeRulesAndWait(
		datasetName: string,
		opts: DataQualityComputeAndWaitOptions = {},
	): Promise<FutureWaitResult> {
		const future = await this.computeRules(datasetName, opts,);
		if (!future.jobId) {
			throw unexpectedResponseError("Data quality compute did not return a future jobId.",);
		}
		return this.client.futures.wait(future.jobId, {
			pollIntervalMs: opts.pollIntervalMs,
			timeoutMs: opts.timeoutMs,
		},);
	}

	async projectStatus(
		opts: DataQualityProjectStatusOptions = {},
	): Promise<DataQualityProjectStatus> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const params = new URLSearchParams();
		addQuery(params, "onlyMonitored", opts.onlyMonitored,);
		const raw = await this.client.get(`${projectPath(pk,)}/status${queryString(params,)}`,);
		return this.client.safeParse(DataQualityProjectStatusSchema, raw, "dataQuality.projectStatus",);
	}

	async projectTimeline(
		opts: DataQualityProjectTimelineOptions = {},
	): Promise<DataQualityTimeline> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const params = new URLSearchParams();
		addQuery(params, "minTimestamp", opts.minTimestamp,);
		addQuery(params, "maxTimestamp", opts.maxTimestamp,);
		const raw = await this.client.get(
			`${projectPath(pk,)}/timeline${queryString(params,)}`,
		);
		return this.client.safeParse(DataQualityTimelineSchema, raw, "dataQuality.projectTimeline",);
	}

	/**
	 * Current Data Quality status of every monitored project the caller can
	 * read (GET /data-quality/status), keyed by project key.
	 */
	async instanceStatus(): Promise<Record<string, unknown>> {
		return this.client.get<Record<string, unknown>>("/public/api/data-quality/status",);
	}

	/**
	 * Last rule outcome per partition (POST /data-quality/get-partitions-status,
	 * `partitions` query parameter repeated as dataikuapi sends it). Without
	 * partitions this asks for `NP`: DSS 15 answers a parameterless call with a
	 * NullPointerException although the docs make it optional.
	 */
	async partitionsStatus(
		datasetName: string,
		opts: DataQualityProjectOptions & { partitions?: string[]; } = {},
	): Promise<Record<string, unknown>> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		const params = new URLSearchParams();
		const partitions = opts.partitions?.length ? opts.partitions : ["NP",];
		for (const partition of partitions) params.append("partitions", partition,);
		return this.client.post<Record<string, unknown>>(
			`${dataQualityPath(pk, datasetName,)}/get-partitions-status${queryString(params,)}`,
		);
	}

	/**
	 * Delete rule computation history for one partition (`NP` for a
	 * non-partitioned dataset, `ALL` for every partition): DELETE
	 * /data-quality/history/{partition}.
	 */
	async deleteHistory(datasetName: string, opts: DataQualityPartitionOptions = {},): Promise<void> {
		const pk = this.resolveProjectKey(opts.projectKey,);
		await this.client.del(
			`${dataQualityPath(pk, datasetName,)}/history/${encodeURIComponent(opts.partition ?? "NP",)}`,
		);
	}
}
