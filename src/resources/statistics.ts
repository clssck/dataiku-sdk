import { UsageError, } from "../cli/usage.js";
import {
	ClientValidationError,
	DataikuError,
	definiteDssFailure,
	dssErrorType,
} from "../errors.js";
import { isRecord, } from "../utils/records.js";
import { BaseResource, } from "./base.js";

export type StatisticsCardSettings = Record<string, unknown>;
export type StatisticsComputationSettings = Record<string, unknown>;

export interface StatisticsDatasetSelection {
	partitionSelectionMethod?: string;
	maxRecords?: number;
	samplingMethod?: string;
	[key: string]: unknown;
}

export interface StatisticsWorksheetDataSpec {
	inputDatasetSmartName?: string;
	datasetSelection?: StatisticsDatasetSelection;
	[key: string]: unknown;
}

export interface StatisticsWorksheetCreateRequest {
	projectKey?: string;
	name?: string;
	dataSpec?: StatisticsWorksheetDataSpec;
	/** The `worksheet_root` card; a single other card or a card array is wrapped in one. */
	rootCard?: StatisticsCardSettings | StatisticsCardSettings[];
	[key: string]: unknown;
}

export interface StatisticsWorksheetUpdateRequest extends StatisticsWorksheetCreateRequest {
	id?: string;
}

export interface StatisticsWorksheet {
	id: string;
	projectKey?: string;
	name?: string;
	dataSpec?: StatisticsWorksheetDataSpec;
	rootCard?: StatisticsCardSettings;
	[key: string]: unknown;
}

export interface StatisticsFutureResponse {
	jobId?: string | null;
	[key: string]: unknown;
}

/** The only card type DSS accepts as a worksheet's `rootCard`. */
export const WORKSHEET_ROOT_CARD_TYPE = "worksheet_root";

/**
 * DSS validates a saved worksheet (null checker) before storing it and answers
 * 500 `NullChecker$UnexpectedNullValue` naming the missing field; nothing is
 * saved, so the write is a definite failure, not an ambiguous outcome.
 */
const NULL_CHECKER_ERROR_TYPE = /NullChecker\$UnexpectedNullValue$/;
const INCOMPLETE_WORKSHEET_HINT =
	"DSS rejected the worksheet before saving it: the field named in the error is missing or has an unknown value (variable types are CONTINUOUS or CATEGORICAL). See `dss commands run --fields statistics.create-worksheet` for card shapes; nothing was saved.";

/**
 * A worksheet body whose `rootCard` is the `worksheet_root` container DSS
 * requires (DSS rejects any other card type there): a card array, or a single
 * card of another type, is wrapped as the root's `cards`. Every other field,
 * and a root card object without a type, passes through unchanged.
 */
export function statisticsWorksheetBody<T extends StatisticsWorksheetCreateRequest,>(body: T,): T {
	if (!isRecord(body,) || body.rootCard === undefined || body.rootCard === null) return body;
	const rootCard: unknown = body.rootCard;
	if (Array.isArray(rootCard,)) {
		return { ...body, rootCard: { type: WORKSHEET_ROOT_CARD_TYPE, cards: rootCard, }, };
	}
	if (isRecord(rootCard,)) {
		return typeof rootCard.type !== "string" || rootCard.type === WORKSHEET_ROOT_CARD_TYPE
			? body
			: { ...body, rootCard: { type: WORKSHEET_ROOT_CARD_TYPE, cards: [rootCard,], }, };
	}
	throw new UsageError(
		"statistics worksheet rootCard must be a card object with a type, or an array of cards.",
		"validation_failed",
		'Use "rootCard":{"type":"worksheet_root","cards":[CARD,...]}, or pass a card or card array to wrap; omit rootCard for an empty worksheet.',
		{ field: "rootCard", },
	);
}

/** A DSS null-checker rejection of a worksheet save, reclassified as a definite failure. */
function worksheetSaveError(error: unknown,): unknown {
	if (
		error instanceof DataikuError
		&& NULL_CHECKER_ERROR_TYPE.test(dssErrorType(error,) ?? "",)
	) {
		return definiteDssFailure(error, INCOMPLETE_WORKSHEET_HINT,);
	}
	return error;
}

function validateWorksheetCreateRequest(body: StatisticsWorksheetCreateRequest,): void {
	const bodyRecord = isRecord(body,) ? body : undefined;
	const dataSpec = bodyRecord?.dataSpec;
	if (!isRecord(dataSpec,) || !isRecord(dataSpec.datasetSelection,)) {
		throw new UsageError(
			"statistics.createWorksheet requires body.dataSpec.datasetSelection.",
			"validation_failed",
			"Include dataSpec.datasetSelection in the worksheet definition.",
			{ requiredField: "dataSpec.datasetSelection", },
		);
	}
}

export class StatisticsResource extends BaseResource {
	/** List statistics worksheets associated with a dataset. */
	async listWorksheets(datasetName: string, projectKey?: string,): Promise<StatisticsWorksheet[]> {
		return this.client.get<StatisticsWorksheet[]>(
			this.worksheetsPath(datasetName, projectKey,),
		);
	}

	/** Get one statistics worksheet definition. */
	async getWorksheet(
		datasetName: string,
		worksheetId: string,
		projectKey?: string,
	): Promise<StatisticsWorksheet> {
		return this.client.get<StatisticsWorksheet>(
			this.worksheetPath(datasetName, worksheetId, projectKey,),
		);
	}

	/** Create a statistics worksheet for a dataset. */
	async createWorksheet(
		datasetName: string,
		body: StatisticsWorksheetCreateRequest,
		projectKey?: string,
	): Promise<StatisticsWorksheet> {
		validateWorksheetCreateRequest(body,);
		const worksheet = statisticsWorksheetBody(body,);
		try {
			return await this.client.post<StatisticsWorksheet>(
				this.worksheetsPath(datasetName, projectKey,),
				worksheet,
			);
		} catch (error) {
			throw worksheetSaveError(error,);
		}
	}

	/** Replace a statistics worksheet definition. */
	async updateWorksheet(
		datasetName: string,
		worksheetId: string,
		body: StatisticsWorksheetUpdateRequest,
		projectKey?: string,
	): Promise<StatisticsWorksheet> {
		const worksheet = statisticsWorksheetBody(body,);
		try {
			return await this.client.put<StatisticsWorksheet>(
				this.worksheetPath(datasetName, worksheetId, projectKey,),
				worksheet,
			);
		} catch (error) {
			throw worksheetSaveError(error,);
		}
	}

	/** Delete a statistics worksheet. */
	async deleteWorksheet(
		datasetName: string,
		worksheetId: string,
		projectKey?: string,
	): Promise<void> {
		await this.client.del(
			this.worksheetPath(datasetName, worksheetId, projectKey,),
		);
	}

	/** Run the root card of a worksheet, returning the DSS future response. */
	async runWorksheet(
		datasetName: string,
		worksheetId: string,
		projectKey?: string,
	): Promise<StatisticsFutureResponse> {
		const worksheet = await this.getWorksheet(datasetName, worksheetId, projectKey,);
		if (!isRecord(worksheet.rootCard,)) {
			throw new ClientValidationError(
				"statistics.runWorksheet requires worksheet.rootCard",
				"validation_failed",
			);
		}
		return this.runCard(datasetName, worksheetId, worksheet.rootCard, projectKey,);
	}

	/** Run a card in the context of a worksheet, returning the DSS future response. */
	async runCard(
		datasetName: string,
		worksheetId: string,
		card: StatisticsCardSettings,
		projectKey?: string,
	): Promise<StatisticsFutureResponse> {
		return this.client.post<StatisticsFutureResponse>(
			`${this.worksheetPath(datasetName, worksheetId, projectKey,)}/actions/run-card`,
			card,
		);
	}

	/** Run a computation in the context of a worksheet, returning the DSS future response. */
	async runComputation(
		datasetName: string,
		worksheetId: string,
		computation: StatisticsComputationSettings,
		projectKey?: string,
	): Promise<StatisticsFutureResponse> {
		return this.client.post<StatisticsFutureResponse>(
			`${this.worksheetPath(datasetName, worksheetId, projectKey,)}/actions/run-computation`,
			computation,
		);
	}

	private worksheetsPath(datasetName: string, projectKey?: string,): string {
		const project = this.enc(projectKey,);
		const dataset = encodeURIComponent(datasetName,);
		return `/public/api/projects/${project}/datasets/${dataset}/statistics/worksheets/`;
	}

	private worksheetPath(datasetName: string, worksheetId: string, projectKey?: string,): string {
		const worksheet = encodeURIComponent(worksheetId,);
		return `${this.worksheetsPath(datasetName, projectKey,)}${worksheet}`;
	}
}
