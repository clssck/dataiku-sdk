import { BaseResource, requirePathSegment, } from "./base.js";

export interface MetricDescriptor {
	id: string;
	[key: string]: unknown;
}

export interface MetricLastValue {
	partition?: string;
	value?: string | number | boolean | null;
	dataType?: string;
	[key: string]: unknown;
}

export interface MetricWithLastValues {
	metric: MetricDescriptor;
	lastValues: MetricLastValue[];
	[key: string]: unknown;
}

export interface MetricValues {
	metrics: MetricWithLastValues[];
	[key: string]: unknown;
}

export interface MetricHistoryValue {
	time?: number;
	value?: string | number | boolean | null;
	dataType?: string;
	[key: string]: unknown;
}

export interface MetricHistory {
	metricId?: string;
	values: MetricHistoryValue[];
	[key: string]: unknown;
}

export interface MetricComputationReport {
	[key: string]: unknown;
}

function datasetPath(encodedProjectKey: string, datasetName: string,): string {
	return `/public/api/projects/${encodedProjectKey}/datasets/${encodeURIComponent(datasetName,)}`;
}

function folderPath(encodedProjectKey: string, folderId: string,): string {
	return `/public/api/projects/${encodedProjectKey}/managedfolders/${encodeURIComponent(folderId,)}`;
}

/** Partition selector for dataset metric reads. */
export interface DatasetMetricsPartitionOptions {
	/**
	 * Partition identifier (e.g. `2026-01-01|EU`), or `ALL` for metric values
	 * computed on the whole dataset. Omitted or empty selects `NP`, the
	 * non-partitioned value, as the official Python client does.
	 */
	partition?: string;
}

/** Omitted/empty selects `NP`; an explicit partition must fit one URL segment. */
function partitionSegment(partition: string | undefined, label: string,): string {
	if (partition === undefined || partition === "") return "NP";
	return encodeURIComponent(requirePathSegment(partition, `${label}: partition`,),);
}

export class MetricsResource extends BaseResource {
	/**
	 * Get the last metric values for a dataset partition
	 * (`GET /projects/{projectKey}/datasets/{datasetName}/metrics/last/{partition}`);
	 * defaults to the non-partitioned `NP` values.
	 */
	async getDatasetMetrics(
		datasetName: string,
		projectKey?: string,
		opts: DatasetMetricsPartitionOptions = {},
	): Promise<MetricValues> {
		const partition = partitionSegment(opts.partition, "metrics.getDatasetMetrics",);
		const pk = this.enc(projectKey,);
		return this.client.get<MetricValues>(
			`${datasetPath(pk, datasetName,)}/metrics/last/${partition}`,
		);
	}

	/** Compute the dataset metrics configured in DSS for the default partition. */
	async computeDatasetMetrics(
		datasetName: string,
		projectKey?: string,
	): Promise<MetricComputationReport> {
		const pk = this.enc(projectKey,);
		return this.client.post<MetricComputationReport>(
			`${datasetPath(pk, datasetName,)}/actions/computeMetrics?partition=`,
		);
	}

	/**
	 * Run the dataset's checks (POST /actions/runChecks/{?partitions}). Without
	 * `checks` DSS runs the checks configured on the dataset; with `checks` it
	 * runs those definitions instead (body `{"checks": [...]}`).
	 */
	async runDatasetChecks(
		datasetName: string,
		opts: { projectKey?: string; partitions?: string; checks?: unknown[]; } = {},
	): Promise<MetricComputationReport> {
		const pk = this.enc(opts.projectKey,);
		const query = opts.partitions ? `?partitions=${encodeURIComponent(opts.partitions,)}` : "";
		return this.client.post<MetricComputationReport>(
			`${datasetPath(pk, datasetName,)}/actions/runChecks/${query}`,
			opts.checks ? { checks: opts.checks, } : undefined,
		);
	}

	/** Get the last metric values for a managed folder. */
	async getFolderMetrics(folderId: string, projectKey?: string,): Promise<MetricValues> {
		const pk = this.enc(projectKey,);
		return this.client.get<MetricValues>(`${folderPath(pk, folderId,)}/metrics/last`,);
	}

	/**
	 * Get the history of one metric for a dataset partition
	 * (`GET …/metrics/history/{partition}?metricLookup=`); defaults to `NP`.
	 */
	async getDatasetMetricHistory(
		datasetName: string,
		metricId: string,
		projectKey?: string,
		opts: DatasetMetricsPartitionOptions = {},
	): Promise<MetricHistory> {
		const partition = partitionSegment(opts.partition, "metrics.getDatasetMetricHistory",);
		const pk = this.enc(projectKey,);
		const params = new URLSearchParams();
		params.set("metricLookup", metricId,);
		return this.client.get<MetricHistory>(
			`${datasetPath(pk, datasetName,)}/metrics/history/${partition}?${params.toString()}`,
		);
	}
}
