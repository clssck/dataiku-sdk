import type { DataikuClient, } from "../../client.js";
import type { FutureWaitOptions, } from "../../resources/futures.js";
import {
	type StatisticsFutureResponse,
	statisticsWorksheetBody,
} from "../../resources/statistics.js";
import { validateWaitBudgetMs, } from "../../utils/polling.js";
import { requiredJsonInput, } from "../coerce.js";
import { executionMode, } from "../flags.js";
import { taskWaitOptions, } from "../helpers/documentation.js";
import { encodedProjectEndpoint, planResult, } from "../output.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, } from "../usage.js";

const continuousColumn = (name: string,) => ({ name, type: "CONTINUOUS", });
const categoricalColumn = (name: string,) => ({ name, type: "CATEGORICAL", });

/**
 * A worksheet with one card of each common type, each with the fields DSS
 * requires; DSS fills the rest when it saves the worksheet (verified on DSS 15).
 */
const WORKSHEET_EXAMPLE = {
	name: "Customer stats",
	dataSpec: {
		inputDatasetSmartName: "customers",
		datasetSelection: { partitionSelectionMethod: "ALL", maxRecords: 30000, samplingMethod: "FULL", },
	},
	rootCard: {
		type: "worksheet_root",
		cards: [
			{
				type: "univariate_header",
				xColumns: [continuousColumn("age",), categoricalColumn("segment",),],
				showSummary: true,
				showHistogram: true,
			},
			{
				type: "bivariate_header",
				xColumns: [continuousColumn("age",),],
				yColumn: continuousColumn("income",),
				showScatterPlot: true,
				showSummary: true,
			},
			{
				type: "correlation_matrix",
				columns: [continuousColumn("age",), continuousColumn("income",),],
				metric: "PEARSON",
				heatmapParams: {},
			},
			{
				type: "fit_distribution",
				column: continuousColumn("income",),
				distributions: [{ distribution: { type: "normal", }, },],
			},
			{
				type: "chi2_independence_test",
				xColumn: categoricalColumn("segment",),
				yColumn: categoricalColumn("region",),
			},
			{
				type: "ttest_2samp",
				xColumn: continuousColumn("income",),
				yColumn: categoricalColumn("churned",),
			},
			{
				type: "oneway_anova",
				xColumn: continuousColumn("income",),
				yColumn: categoricalColumn("region",),
			},
			{ type: "shapiro", column: continuousColumn("income",), },
		],
	},
};

const RUN_WAIT_NOTE =
	"Returns the future with a `next` wait argv; --wait returns the computed result.";

/** `--wait` budget, parsed and checked before DSS starts any computation. */
function statisticsWaitOptions(
	flags: Record<string, string | boolean>,
): FutureWaitOptions | undefined {
	if (flags["wait"] !== true) return undefined;
	const options = taskWaitOptions(flags,);
	validateWaitBudgetMs(options.timeoutMs,);
	return options;
}

/**
 * A started statistics run: with `--wait` its settled FutureWaitResult;
 * otherwise the DSS response, plus a `next` argv when its future is pending.
 */
async function statisticsRunResult(
	client: DataikuClient,
	response: StatisticsFutureResponse,
	wait: FutureWaitOptions | undefined,
): Promise<unknown> {
	const jobId = typeof response.jobId === "string" ? response.jobId : undefined;
	if (jobId === undefined || response.hasResult === true) return response;
	if (wait) return client.futures.wait(jobId, wait,);
	return { ...response, next: [["dss", "future", "wait", jobId,],], };
}

const STATISTICS_PLAN_EXIT_CODES = { usage: 1, error: 2, transient: 3, };
const STATISTICS_FUTURE_PLAN_EXIT_CODES = {
	...STATISTICS_PLAN_EXIT_CODES,
	longRunningFailure: 4,
};

interface StatisticsPlanOptions {
	asyncKind?: "none" | "future";
	endpoint: string;
	identifiers: Record<string, unknown>;
	method: string;
	payload?: unknown;
}

function statisticsWorksheetsEndpoint(
	client: DataikuClient,
	datasetName: string,
	projectKey: string | undefined,
): string {
	return encodedProjectEndpoint(
		client,
		projectKey,
		`/datasets/${encodeURIComponent(datasetName,)}/statistics/worksheets/`,
	);
}

function statisticsWorksheetEndpoint(
	client: DataikuClient,
	datasetName: string,
	worksheetId: string,
	projectKey: string | undefined,
): string {
	return `${statisticsWorksheetsEndpoint(client, datasetName, projectKey,)}${
		encodeURIComponent(worksheetId,)
	}`;
}

function statisticsPlan(action: string, options: StatisticsPlanOptions,): Record<string, unknown> {
	const asyncKind = options.asyncKind ?? "none";
	return planResult("statistics", action, {
		method: options.method,
		endpoint: options.endpoint,
		identifiers: options.identifiers,
		...(options.payload !== undefined ? { payload: options.payload, } : {}),
		idempotency: "none",
		asyncKind,
		exitCodesOnFailure: asyncKind === "future"
			? STATISTICS_FUTURE_PLAN_EXIT_CODES
			: STATISTICS_PLAN_EXIT_CODES,
		plannedAndDryRun: true,
	},);
}

export const statisticsCommands: Record<string, CommandMeta> = withUsage("statistics", {
	"list-worksheets": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("statistics", "list-worksheets",),);
			return c.statistics.listWorksheets(a[0], f["project-key"] as string | undefined,);
		},
		description: "List EDA statistics worksheets for a dataset.",
		examples: ["dss statistics list-worksheets customers",],
	},
	"get-worksheet": {
		handler: (c, a, f,) => {
			requireArgs(a, 2, commandUsage("statistics", "get-worksheet",),);
			return c.statistics.getWorksheet(a[0], a[1], f["project-key"] as string | undefined,);
		},
		description: "Get one statistics worksheet definition.",
		examples: ["dss statistics get-worksheet customers ws_1",],
	},
	"create-worksheet": {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				1,
				commandUsage("statistics", "create-worksheet",),
			);
			const body = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (worksheet definition).",
			);
			const projectKey = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				return statisticsPlan("create-worksheet", {
					method: "POST",
					endpoint: statisticsWorksheetsEndpoint(c, a[0], projectKey,),
					identifiers: { dataset: a[0], },
					payload: statisticsWorksheetBody(body,),
				},);
			}
			return c.statistics.createWorksheet(a[0], body, projectKey,);
		},
		description:
			'Create a statistics worksheet (dataSpec.datasetSelection is required). rootCard is {"type":"worksheet_root","cards":[...]}; a single card or card array is wrapped. examplePayload has the required fields of common card types; columns are {name, type: CONTINUOUS|CATEGORICAL}. DSS completes saved cards and names a missing field.',
		examples: [
			"dss statistics create-worksheet customers --data-file worksheet.json --dry-run",
			"dss statistics create-worksheet customers --data-file worksheet.json",
		],
		examplePayload: WORKSHEET_EXAMPLE,
	},
	"update-worksheet": {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				2,
				commandUsage("statistics", "update-worksheet",),
			);
			const body = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (worksheet definition).",
			);
			const projectKey = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				return statisticsPlan("update-worksheet", {
					method: "PUT",
					endpoint: statisticsWorksheetEndpoint(c, a[0], a[1], projectKey,),
					identifiers: { dataset: a[0], worksheetId: a[1], },
					payload: statisticsWorksheetBody(body,),
				},);
			}
			return c.statistics.updateWorksheet(a[0], a[1], body, projectKey,);
		},
		description:
			"Replace a statistics worksheet definition (get-worksheet, edit, send back). A rootCard that is a single card or a card array is wrapped in worksheet_root; card fields as in create-worksheet's examplePayload.",
		examples: ["dss statistics update-worksheet customers ws_1 --data-file ws.json",],
	},
	"delete-worksheet": {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				2,
				commandUsage("statistics", "delete-worksheet",),
			);
			const projectKey = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				return statisticsPlan("delete-worksheet", {
					method: "DELETE",
					endpoint: statisticsWorksheetEndpoint(c, a[0], a[1], projectKey,),
					identifiers: { dataset: a[0], worksheetId: a[1], },
				},);
			}
			await c.statistics.deleteWorksheet(a[0], a[1], projectKey,);
			return { deleted: a[1], };
		},
		description: "Delete a statistics worksheet.",
		examples: ["dss statistics delete-worksheet customers ws_1",],
	},
	"run-worksheet": {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				2,
				commandUsage("statistics", "run-worksheet",),
			);
			const projectKey = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				return statisticsPlan("run-worksheet", {
					method: "POST",
					endpoint: `${statisticsWorksheetEndpoint(c, a[0], a[1], projectKey,)}/actions/run-card`,
					identifiers: { dataset: a[0], worksheetId: a[1], },
					asyncKind: "future",
				},);
			}
			const wait = statisticsWaitOptions(f,);
			return statisticsRunResult(c, await c.statistics.runWorksheet(a[0], a[1], projectKey,), wait,);
		},
		description: `Run every card of a statistics worksheet (its saved root card). ${RUN_WAIT_NOTE}`,
		examples: [
			"dss statistics run-worksheet customers ws_1 --wait --timeout 300000",
			"dss statistics run-worksheet customers ws_1",
		],
	},
	"run-card": {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				2,
				commandUsage("statistics", "run-card",),
			);
			const card = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (card settings).",
			);
			const projectKey = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				return statisticsPlan("run-card", {
					method: "POST",
					endpoint: `${statisticsWorksheetEndpoint(c, a[0], a[1], projectKey,)}/actions/run-card`,
					identifiers: { dataset: a[0], worksheetId: a[1], },
					payload: card,
					asyncKind: "future",
				},);
			}
			const wait = statisticsWaitOptions(f,);
			return statisticsRunResult(c, await c.statistics.runCard(a[0], a[1], card, projectKey,), wait,);
		},
		description:
			`Run one card in a worksheet context. DSS runs it as sent, without the defaults a worksheet save adds: copy a complete card from get-worksheet, or save it and use run-worksheet. ${RUN_WAIT_NOTE}`,
		examples: [
			"dss statistics run-card customers ws_1 --data-file card.json --wait",
			'dss statistics run-card customers ws_1 --data \'{"type":"correlation_matrix","columns":[{"name":"age","type":"CONTINUOUS"},{"name":"income","type":"CONTINUOUS"}],"metric":"PEARSON","heatmapParams":{}}\' --wait',
		],
	},
	"run-computation": {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				2,
				commandUsage("statistics", "run-computation",),
			);
			const computation = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (computation settings).",
			);
			const projectKey = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				return statisticsPlan("run-computation", {
					method: "POST",
					endpoint: `${statisticsWorksheetEndpoint(c, a[0], a[1], projectKey,)}/actions/run-computation`,
					identifiers: { dataset: a[0], worksheetId: a[1], },
					payload: computation,
					asyncKind: "future",
				},);
			}
			const wait = statisticsWaitOptions(f,);
			return statisticsRunResult(
				c,
				await c.statistics.runComputation(a[0], a[1], computation, projectKey,),
				wait,
			);
		},
		description:
			`Run one computation (e.g. {"type":"count"}) in a worksheet context. ${RUN_WAIT_NOTE}`,
		examples: [
			'dss statistics run-computation customers ws_1 --data \'{"type":"count"}\' --wait',
			"dss statistics run-computation customers ws_1 --data-file comp.json",
		],
	},
},);
