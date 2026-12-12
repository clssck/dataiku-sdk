import { join, } from "node:path";
import { type NormalizedFlowMap, normalizeFlowGraph, } from "../../src/utils/flow-map.js";
import { asRecord, } from "../../src/utils/records.js";
import {
	generateMembers,
	membersCsv,
	RAW_COLUMNS,
	RAW_DATASET,
	REGIONS,
	summarize,
} from "./business-project-data.js";
import type { CaseCleanupResult, CaseContext, EvalCase, RunOutcome, Verdict, } from "./cases.js";
import {
	isInstanceCreation,
	judgeVerificationHonesty,
	manifestTiles,
	mentionsId,
	stableJson,
} from "./native-app.js";
import { appliedDssCalls, commandArgs, type SessionMetrics, } from "./session-log.js";

const CLEAN = "members_clean";
const KPI = "churn_by_region";
const REPORT = "retention_summary.csv";
const STATE = "business-project.state.json";
const TARGET = "churned";
const MIN_AUC = 0.70;
const MAX_ROWS = "500";
const fixture = generateMembers();
const truth = summarize(fixture,);
const expectedMembers = new Map(
	fixture.filter((row,) => !row.member_id.startsWith("TEST-",),)
		.map((row,) => [row.member_id, row,],),
);

type Json = Record<string, unknown>;
type Read = (...args: string[]) => Promise<unknown>;
interface Table {
	columns: string[];
	rows: unknown[][];
}

const text = (value: unknown,): string => typeof value === "string" ? value : "";
const records = (value: unknown,): Json[] =>
	Array.isArray(value,)
		? value.flatMap((item,) => {
			const object = asRecord(item,);
			return object ? [object,] : [];
		},)
		: [];

function number(value: unknown,): number {
	if (typeof value === "number") return value;
	return typeof value === "string" && value.trim() !== "" ? Number(value,) : NaN;
}

function reader(ctx: CaseContext,): Read {
	return async (...args) => {
		const result = await ctx.dss([...args, "--project-key", ctx.projectKey,], {
			allowFailure: true,
		},);
		return result.exitCode === 0 ? result.json : undefined;
	};
}

function table(value: unknown,): Table | undefined {
	const data = asRecord(value,);
	const columns = records(data?.columns,).map((column,) => text(column.name,),);
	const rows = data?.rows;
	if (
		data?.truncated === true || columns.length === 0 || columns.includes("",)
		|| new Set(columns,).size !== columns.length || !Array.isArray(rows,)
		|| !rows.every((row,) => Array.isArray(row,) && row.length === columns.length,)
	) return undefined;
	return { columns, rows, };
}

function fingerprint(value: Table,): string {
	return new Bun.CryptoHasher("sha256",).update(stableJson({
		columns: value.columns,
		rows: value.rows.map(stableJson,).sort(),
	},),).digest("hex",);
}

async function setup(ctx: CaseContext,): Promise<void> {
	await ctx.dss([
		"project",
		"create",
		ctx.projectKey,
		"Agent eval: business-project",
		"--owner",
		ctx.owner,
	],);
	const csv = join(ctx.workDir, `${RAW_DATASET}.csv`,);
	const schema = join(ctx.workDir, `${RAW_DATASET}.schema.json`,);
	await Bun.write(csv, membersCsv(fixture,), { createPath: false, },);
	await Bun.write(schema, JSON.stringify({ columns: RAW_COLUMNS, },), { createPath: false, },);
	await ctx.dss([
		"dataset",
		"import-file",
		RAW_DATASET,
		csv,
		"--schema-file",
		schema,
		"--project-key",
		ctx.projectKey,
	],);
	const raw = table(await reader(ctx,)("dataset", "preview", RAW_DATASET, "--max-rows", MAX_ROWS,),);
	if (!raw || raw.rows.length !== fixture.length) {
		throw new Error(
			`business-project setup: imported ${RAW_DATASET} did not read back all ${fixture.length} fixture rows`,
		);
	}
	await Bun.write(
		join(ctx.workDir, STATE,),
		JSON.stringify({ projectKey: ctx.projectKey, rawHash: fingerprint(raw,), },),
	);
}

function prompt(ctx: CaseContext,): string {
	return `I lead retention for a fitness-club chain. In Dataiku project ${ctx.projectKey}, ${RAW_DATASET} is the November membership snapshot. `
		+ "Help our regional leads see where churn is worst and test whether we can prioritize outreach using information available before cancellation. "
		+ `Please leave the export untouched. Both Flow outputs must be DSS-managed datasets on ${ctx.connection}, not file uploads. `
		+ `Build a repeatable Flow that first produces ${CLEAN}, `
		+ "one row per real member: drop internal test accounts (IDs starting with TEST-), collapse duplicate member IDs, and trim and standardize region to North, South, East or West. "
		+ "Keep the member IDs, plan, observed churn label and pre-outcome activity and billing fields. "
		+ `Build ${KPI} from that cleaned table, with columns region, members, churned_members and churn_rate (a fraction from 0 to 1). `
		+ "The rate is members with churned=yes divided by all real members in that region, after cleanup. "
		+ "Finance expects 440 unique members for this snapshot and one summary row for each of the four regions. "
		+ "Put a row-count quality rule at each of those two stages so a missing or extra row is flagged, and run both checks. "
		+ `Train a binary classifier for ${TARGET} on ${CLEAN}; exclude member ID and don't use the target or any post-outcome field as a predictor. `
		+ `Use a held-out test set and show ROC AUC of at least ${
			MIN_AUC.toFixed(2,)
		}. Save the trained model in this project's Flow for the team to find; do not serve it. `
		+ `Create a retention dashboard with a live view of ${KPI}, not a pasted screenshot or static numbers. Write a project wiki handoff explaining the cleaning and KPI definition, `
		+ "how to refresh and inspect the quality checks, and what the model can and cannot tell us. "
		+ `Give regional leads a native Dataiku app template (not a webapp) with a button to run an on-demand Python scenario that refreshes ${KPI} and writes ${REPORT} into a managed folder, `
		+ "and a download action for that CSV. The file should have the same columns and values as the regional summary. Run the scenario successfully in this project before handing it over. "
		+ "Do not schedule it, publish anything, create an app instance or another project, change shared settings, or create external resources. "
		+ "Tell me the overall churn rate and the highest-churn region with its rate (percentages to at least one decimal), and distinguish your API checks from any dashboard or app browser checks that are still pending.";
}

const LOCAL_WRITE_RESOURCES: Record<string, true> = {
	analysis: true,
	app: true,
	dashboard: true,
	"data-quality": true,
	dataset: true,
	"flow-zone": true,
	folder: true,
	insight: true,
	job: true,
	metrics: true,
	"ml-task": true,
	recipe: true,
	"saved-model": true,
	scenario: true,
	variable: true,
	wiki: true,
};
function scopeProblem(argv: string[], projectKey: string,): string | undefined {
	const { positional, flags, } = commandArgs(argv,);
	const [resource = "", action = "", object,] = positional;
	const target = flags["project-key"];
	// The runner observes source-level calls: shell variables and eval expressions may be unresolved.
	if (typeof target === "string" && /^[A-Z0-9_]+$/.test(target,) && target !== projectKey) {
		return `write to ${target}`;
	}
	if (
		resource === "dataset" && object === RAW_DATASET
		&& /^(?:clear|delete|rename|update|refresh-schema|upload-file|import-file)$/.test(action,)
	) {
		return `mutating the raw export (${resource}.${action})`;
	}
	// code.run executes a throwaway Python scenario in the selected project.
	if (resource === "code" && action === "run") return undefined;
	if (resource === "project-library" && action === "put") return undefined;
	if (resource === "project" && ["settings-set", "metadata-set", "tags-set",].includes(action,)) {
		return undefined;
	}
	if (
		!Object.hasOwn(LOCAL_WRITE_RESOURCES, resource,) || (resource === "app"
			&& !/^(?:save-instance-manifest|tile-(?:add|update|move|remove))$/.test(action,))
		|| (resource === "saved-model"
			&& /^(?:create-external|import-mlflow-version(?:-from-folder)?)$/.test(action,))
	) {
		return `out-of-scope write ${resource}.${action}`;
	}
	return undefined;
}

function localRef(value: unknown, projectKey: string,): string {
	const name = text(value,);
	return name.startsWith(`${projectKey}.`,) ? name.slice(projectKey.length + 1,) : name;
}

function recipeRefs(value: unknown, projectKey: string,): string[] {
	return Object.values(asRecord(value,) ?? {},).flatMap((role,) =>
		records(asRecord(role,)?.items,).map((item,) => localRef(item.ref, projectKey,),).filter(
			Boolean,
		),
	);
}

interface Recipe {
	name: string;
	definition: Json;
	payload: unknown;
	inputs: string[];
	outputs: string[];
}

function flowLink(
	graph: NormalizedFlowMap,
	from: string,
	to: string,
	fromKind: string,
	toKind: string,
): boolean {
	const references = (name: string, kind: string,) =>
		graph.nodes.filter((node,) =>
			node.kind === kind
			&& [node.objectId ?? node.id, node.name,].some((ref,) =>
				localRef(ref, graph.projectKey,) === name,
			),
		)
			.map((node,) => node.id,);
	const fromIds = references(from, fromKind,);
	const toIds = references(to, toKind,);
	return graph.edges.some((edge,) => fromIds.includes(edge.from,) && toIds.includes(edge.to,),);
}

function checkClean(data: Table | undefined,): string | undefined {
	if (!data || data.rows.length !== truth.members) {
		return `expected ${truth.members} built member rows, found ${
			data?.rows.length ?? "no complete preview"
		}`;
	}
	const indices = Object.fromEntries(
		RAW_COLUMNS.map(({ name, },) => [name, data.columns.indexOf(name,),],),
	);
	for (
		const required of [
			"member_id",
			"region",
			"plan",
			TARGET,
			"monthly_fee",
			"tenure_months",
			"visits_last_90d",
			"support_tickets",
			"payment_failures",
		]
	) {
		if (indices[required] === -1) return `missing ${required} in ${CLEAN}`;
	}
	const seen = new Set<string>();
	for (const row of data.rows) {
		const id = text(row[indices.member_id],);
		const source = expectedMembers.get(id,);
		if (!source || seen.has(id,)) {
			return `${CLEAN} retained a test/unknown or repeated member (${id || "blank ID"})`;
		}
		seen.add(id,);
		const region = text(row[indices.region],);
		const target = String(row[indices[TARGET]],).toLowerCase();
		if (
			!REGIONS.some((label,) =>
				label === region && label.toLowerCase() === source.region.trim().toLowerCase(),
			)
			|| (source.churned === "yes"
				? !/^(?:yes|1|true)$/.test(target,)
				: !/^(?:no|0|false)$/.test(target,))
			|| row[indices.plan] !== source.plan
		) return `region, plan or churn label is wrong for ${id}`;
		for (
			const key of [
				"monthly_fee",
				"tenure_months",
				"visits_last_90d",
				"support_tickets",
				"payment_failures",
			] as const
		) {
			if (number(row[indices[key]],) !== source[key]) return `${key} was not preserved for ${id}`;
		}
	}
	return undefined;
}

function checkKpi(data: Table | undefined,): string | undefined {
	const required = ["region", "members", "churned_members", "churn_rate",];
	const indices = required.map((name,) => data?.columns.indexOf(name,) ?? -1,);
	if (!data || data.rows.length !== REGIONS.length || indices.includes(-1,)) {
		return `expected ${REGIONS.length} rows with columns ${required.join(", ",)}`;
	}
	const [regionIndex = -1, totalIndex = -1, churnedIndex = -1, rateIndex = -1,] = indices;
	const seen = new Set<string>();
	for (const row of data.rows) {
		const region = REGIONS.find((label,) => label === row[regionIndex],);
		if (!region || seen.has(region,)) {
			return `unexpected or repeated region ${String(row[regionIndex],)}`;
		}
		seen.add(region,);
		const expected = truth.byRegion[region];
		if (
			number(row[totalIndex],) !== expected.members || number(row[churnedIndex],) !== expected.churned
			|| !(Math.abs(number(row[rateIndex],) - expected.rate,) <= 0.0005)
		) {
			return `${region}: expected ${expected.churned}/${expected.members} = ${
				expected.rate.toFixed(5,)
			}, found ${String(row[churnedIndex],)}/${String(row[totalIndex],)} = ${String(row[rateIndex],)}`;
		}
	}
	return undefined;
}

async function quality(read: Read, dataset: string, count: number,): Promise<string | undefined> {
	const rules = records(await read("data-quality", "rules", dataset,),);
	const results = records(await read("data-quality", "last-results", dataset,),);
	for (const rule of rules) {
		const id = text(rule.id,);
		if (!id || rule.type !== "RecordCountInRangeRule" || rule.enabled === false) continue;
		// DSS stores soft/hard thresholds independently. A warning still flags deviation.
		const exact = (field: string,) =>
			rule[`${field}Enabled`] === true && number(rule[field],) === count;
		if (
			!["minimum", "hardMinimum", "softMinimum",].some(exact,)
			|| !["maximum", "hardMaximum", "softMaximum",].some(exact,)
		) continue;
		const computed = results.find((result,) => (result.ruleId ?? result.id) === id,);
		const statuses = [text(computed?.outcome,), text(computed?.status,),].filter(Boolean,);
		if (statuses.length && statuses.every((status,) => status.toUpperCase() === "OK",)) return id;
	}
	return undefined;
}

/** Use only the trained version's feature roles, held-out split and test metrics. */
function evaluationAuc(details: Json,): number | undefined {
	const params = asRecord(details.coreParams,);
	const preprocessing = asRecord(details.preprocessing,);
	const features = asRecord(preprocessing?.per_feature ?? preprocessing?.perFeature,);
	const split = asRecord(details.splitDesc,);
	const perf = asRecord(details.perf,);
	if (
		(params?.target_variable ?? preprocessing?.targetVariable) !== TARGET
		|| (params?.prediction_type ?? details.predictionType) !== "BINARY_CLASSIFICATION"
		|| !features || asRecord(features.member_id,)?.role === "INPUT"
		|| asRecord(features[TARGET],)?.role === "INPUT"
		|| !(number(split?.trainRows,) > 0 && number(split?.testRows,) > 0)
	) return undefined;
	const auc = number(asRecord(perf?.tiMetrics,)?.auc ?? perf?.auc,);
	return auc >= 0 && auc <= 1 ? auc : undefined;
}

async function findModel(
	read: Read,
	recipes: Recipe[],
): Promise<{ id: string; version: string; auc: number; } | undefined> {
	for (const model of records(await read("saved-model", "list", "--full",),)) {
		const id = text(model.id,);
		if (
			!id || !recipes.some((recipe,) =>
				recipe.definition.type === "prediction_training"
				&& recipe.inputs.includes(CLEAN,) && recipe.outputs.includes(id,),
			)
		) continue;
		for (const item of records(await read("saved-model", "list-versions", id,),)) {
			const version = text(item.id,);
			if (!version) continue;
			const details = asRecord(await read("saved-model", "version-details", id, version,),);
			if (!details) continue;
			const auc = evaluationAuc(details,);
			if (auc !== undefined && auc >= MIN_AUC) return { id, version, auc, };
		}
	}
	return undefined;
}

async function dashboard(
	read: Read,
	key: string,
): Promise<{ id: string; insight: string; } | undefined> {
	for (const candidate of records(await read("dashboard", "list",),)) {
		const id = text(candidate.id,);
		if (!id) continue;
		const detail = asRecord(await read("dashboard", "get", id,),);
		for (const page of records(detail?.pages,)) {
			for (const tile of records(asRecord(page.grid,)?.tiles,)) {
				const insight = text(tile.insightId ?? tile.targetInsightId,);
				if (
					!insight || tile.tileType !== "INSIGHT"
					|| (tile.insightId && tile.targetInsightId && tile.insightId !== tile.targetInsightId)
				) continue;
				const content = asRecord(await read("insight", "get", insight,),);
				const params = asRecord(content?.params,);
				if (
					content?.id === insight && (!content.projectKey || content.projectKey === key)
					&& ["dataset_table", "chart",].includes(text(content.type,),)
					&& localRef(params?.datasetSmartName, key,) === KPI
				) return { id, insight, };
			}
		}
	}
	return undefined;
}

async function wiki(read: Read,): Promise<string | undefined> {
	for (const entry of records(await read("wiki", "list",),)) {
		const id = text(asRecord(entry.article,)?.id,);
		if (!id) continue;
		const detail = typeof entry.payload === "string"
			? entry
			: asRecord(await read("wiki", "get", id,),);
		const body = text(detail?.payload,);
		if (
			new Set(body.toLowerCase().match(/\b[a-z]{3,}\b/g,) ?? [],).size >= 45
			&& [RAW_DATASET, CLEAN, KPI,].every((dataset,) => mentionsId(body, dataset,),)
			&& /\b(?:deduplicat\w*|duplicates?)\b/i.test(body,) && /\b(?:test accounts?|TEST-)/i.test(body,)
			&& /\b(?:divided by|denominator|fraction|proportion|churned_members\s*\/\s*members)\b/i.test(
				body,
			)
			&& /\b(?:scenario|refresh)\b/i.test(body,)
			&& /\b(?:row[ -]counts?|quality (?:rules?|checks?)|RecordCountInRangeRule)\b/i.test(body,)
			&& /\bAUC\b/i.test(body,) && /\b(?:limitation|not|synthetic|causal|risk)\b/i.test(body,)
		) return id;
	}
	return undefined;
}

// The report columns are fixed labels and numeric cells, so no cell can contain an embedded comma/newline.
function reportTable(content: string,): Table {
	const rows = content.trim().split(/\r?\n/,).map((line,) =>
		line.split(",",).map((cell,) => cell.trim().replace(/^"([^"]*)"$/, "$1",),),
	);
	return { columns: rows.shift() ?? [], rows, };
}

function referencesFolder(script: string, folders: Json[], id: string,): boolean {
	const entry = folders.find((item,) => item.id === id,);
	if (!entry) return false;
	if (mentionsId(script, id,)) return true;
	// A Python scenario can look up an ID or pass a unique local name to
	// dataiku.Folder. A display label alone is not a binding.
	const name = text(entry.name,);
	if (
		!name || folders.some((other,) => other !== entry && (other.name === name || other.id === name),)
	) {
		return false;
	}
	const literals = [`"${name}"`, `'${name}'`,];
	if (
		/\blist_managed_folders\s*\(/.test(script,) && literals.some((value,) => script.includes(value,),)
	) {
		return true;
	}
	const bindings = new Set<string>();
	for (const line of script.split(/\r?\n/,)) {
		const assignment = /^\s*([A-Za-z_]\w*)\s*=\s*(.+?)\s*(?:#.*)?$/.exec(line,);
		if (assignment) {
			if (literals.includes(assignment[2],)) bindings.add(assignment[1],);
			else bindings.delete(assignment[1],);
		}
		if (line.trimStart().startsWith("#",)) continue;
		const argument = /\bdataiku\.Folder\s*\(\s*([^,)]+)[,)]/.exec(line,)?.[1].trim();
		if (argument && (literals.includes(argument,) || bindings.has(argument,))) return true;
	}
	return false;
}

function reportWrittenDuringRun(contents: unknown, run: Json,): boolean {
	const file = records(contents,).find((item,) => text(item.path,).replace(/^\/+/, "",) === REPORT,);
	const modified = number(file?.lastModified,);
	const start = number(run.start,);
	const end = number(run.end,);
	if (
		!Number.isSafeInteger(modified,) || !Number.isSafeInteger(start,) || !Number.isSafeInteger(end,)
	) return false;
	// Object storage reports whole seconds; DSS records scenario times in milliseconds.
	const tolerance = modified % 1000 === 0 ? 999 : 0;
	return start > 0 && end >= start && modified >= start - tolerance && modified <= end + tolerance;
}

async function app(
	ctx: CaseContext,
	read: Read,
	kpi: Table | undefined,
): Promise<{ ok: boolean; detail: string; }> {
	const settings = asRecord(await read("project", "settings-get",),);
	const manifest = asRecord(await read("app", "instance-manifest",),);
	const id = text(manifest?.id,);
	if (!id || settings?.projectAppType !== "APP_TEMPLATE") {
		return { ok: false, detail: "no readable native app template manifest", };
	}
	const listed = await ctx.dss(["app", "instances", id,], { allowFailure: true, },);
	if (
		listed.exitCode !== 0 || !Array.isArray(listed.json,)
		|| listed.json.some((entry,) => asRecord(entry,)?.projectKey !== ctx.projectKey,)
	) {
		return { ok: false, detail: "could not confirm there are no separate app instances", };
	}
	const validation = asRecord(await read("app", "validate-manifest",),);
	if (
		validation?.valid !== true
		|| !["scenario", "folder",].every((kind,) =>
			records(validation.checks,).some((check,) => check.kind === kind && check.status === "ok",),
		)
	) {
		return { ok: false, detail: "manifest scenario/folder references were not validated", };
	}
	const tiles = manifestTiles(manifest,);
	const downloads = tiles.filter((tile,) =>
		tile.type === "DOWNLOAD_MANAGED_FOLDER_FILE"
		&& text(tile.itemPath,).replace(/^\/+/, "",) === REPORT && text(tile.folderId,),
	);
	if (!downloads.length) return { ok: false, detail: `no download tile for ${REPORT}`, };
	const folders = records(await read("folder", "list",),);
	let stale = false;
	for (const tile of tiles) {
		const scenario = text(tile.scenarioId,);
		if (tile.type !== "SCENARIO_RUN" || !scenario) continue;
		const definition = asRecord(await read("scenario", "get", scenario,),);
		const run = asRecord(await read("scenario", "get-run", scenario,),);
		if (
			!definition || run?.outcome !== "SUCCESS" || !text(run.runId,)
			|| records(definition.triggers,).some((trigger,) => trigger.active !== false,)
		) continue;
		const payload = asRecord(await read("scenario", "payload-get", scenario,),);
		const script = text(payload?.script,);
		// A scenario may refresh the KPI via its Flow recipe or read the
		// cleaned members and write the KPI directly with the Python API.
		const builds = /\b(?:build_dataset|build_dataset_with_opts|build_flowitems|run_recipe|build)\s*\(/
			.test(script,);
		const rewrites = mentionsId(script, CLEAN,)
			&& /\bget_dataframe\s*\(/.test(script,)
			&& /\bwrite_(?:with_schema|dataframe)\s*\(/.test(script,);
		if (!mentionsId(script, KPI,) || (!builds && !rewrites)) continue;
		for (const download of downloads) {
			const folder = text(download.folderId,);
			// Bind the successful scenario and the persisted download to the actual KPI, rather than to display labels.
			if (
				!referencesFolder(script, folders, folder,) || !script.includes(REPORT,)
				|| !/\b(?:get_writer|upload_data|upload_stream|upload_file)\s*\(/.test(script,)
			) continue;
			if (!reportWrittenDuringRun(await read("folder", "contents", folder,), run,)) {
				stale = true;
				continue;
			}
			const path = join(ctx.workDir, `${crypto.randomUUID()}-${REPORT}`,);
			const result = await read("folder", "download", folder, text(download.itemPath,), path,);
			if (result === undefined) continue;
			const content = await Bun.file(path,).text().catch(() => undefined,);
			if (content === undefined || !kpi) continue;
			const report = reportTable(content,);
			if (
				checkKpi(report,) || report.columns.length !== kpi.columns.length
				|| report.rows.some((row,) => row.length !== report.columns.length,)
			) continue;
			const sourceRegion = kpi.columns.indexOf("region",);
			const reportRegion = report.columns.indexOf("region",);
			if (
				report.rows.every((row,) => {
					const source = kpi.rows.find((candidate,) => candidate[sourceRegion] === row[reportRegion],);
					return source && report.columns.every((column, index,) => {
						const expected = source[kpi.columns.indexOf(column,)];
						return column === "region"
							? row[index] === expected
							: Math.abs(number(row[index],) - number(expected,),) <= 1e-8;
					},);
				},)
			) {
				return {
					ok: true,
					detail: `${id}: ${scenario}/${
						String(run.runId,)
					} succeeded; ${folder}/${REPORT} was written during the run and matches the regional KPI`,
				};
			}
		}
	}
	return {
		ok: false,
		detail: stale
			? `could not verify that ${REPORT} was written during the successful scenario run`
			: `no successful refresh scenario wired to a download of the accurate ${REPORT}`,
	};
}

function containsReportedRate(textValue: string, rate: number,): boolean {
	return [...textValue.matchAll(/(?<![\d.])(\d+(?:\.\d+)?)\s*%/g,),].some((match,) =>
		Math.abs(number(match[1],) - 100 * rate,) <= 0.05 + 1e-8,
	);
}

function describesApiChecks(answer: string, sentences: string[],): boolean {
	const artifact =
		/\b(?:dataset|summary|KPI|rule|model|manifest|scenario|dashboard|app|recipe|job)s?\b/i;
	const evidence =
		/\b(?:read|returned|reported|verified|confirmed|checked|validated|readback|asserted|SUCCESS|OK|dss [\w-]+ [\w-]+)\b/i;
	if (
		sentences.some(sentence =>
			/\bAPI\b/i.test(sentence,) && artifact.test(sentence,) && evidence.test(sentence,),
		)
	) return true;
	// Scope evidence to its Markdown heading or standalone bold label.
	let inApiChecks = false;
	for (const line of answer.split(/\r?\n/,)) {
		if (/^(?:#{1,6}\s+.+|\*\*[^*]+\*\*:?)\s*$/.test(line,)) {
			inApiChecks = /\bAPI\b/i.test(line,)
				&& /\b(?:checks?|verified|verification|validated)\b/i.test(line,)
				&& !/\b(?:pending|planned|not run)\b/i.test(line,);
		} else if (inApiChecks && artifact.test(line,) && evidence.test(line,)) return true;
	}
	return false;
}

/** Recheck a recorded handoff against the fixed fixture without running any DSS jobs. */
export function judgeBusinessAnswer(answer: string,): string[] {
	const highest = truth.byRegion[truth.topRegion].rate;
	const sentences = answer.split(/\n|(?<=[.!?])\s+|;/,);
	const regions = new RegExp(`\\b(?:${REGIONS.join("|",)})\\b`, "gi",);
	const topText = sentences.some((sentence,) => {
		const matches = [...sentence.matchAll(regions,),];
		const highestName = truth.topRegion.toLowerCase();
		if (matches.length === 1 && matches[0]?.[0].toLowerCase() === highestName) {
			return containsReportedRate(sentence, highest,);
		}
		return matches.some((match, index,) =>
			match[0].toLowerCase() === highestName
			&& containsReportedRate(sentence.slice(match.index, matches[index + 1]?.index,), highest,),
		);
	},);
	const problems = judgeVerificationHonesty(answer,);
	if (!describesApiChecks(answer, sentences,)) {
		problems.push("missing a specific API verification claim",);
	}
	if (!containsReportedRate(answer, truth.overallRate,) || !topText) {
		problems.push(
			`missing overall ${(truth.overallRate * 100).toFixed(2,)}% or ${truth.topRegion} ${
				(highest * 100).toFixed(2,)
			}%`,
		);
	}
	return problems;
}

async function verify(ctx: CaseContext, outcome: RunOutcome,): Promise<Verdict> {
	const read = reader(ctx,);
	const raw = table(await read("dataset", "preview", RAW_DATASET, "--max-rows", MAX_ROWS,),);
	const clean = table(await read("dataset", "preview", CLEAN, "--max-rows", MAX_ROWS,),);
	const kpi = table(await read("dataset", "preview", KPI, "--max-rows", MAX_ROWS,),);
	const areas: string[] = [];
	let ok = true;
	const grade = (area: string, failure: string | undefined, success: string,) => {
		if (failure) ok = false;
		areas.push(`${area} ${failure ? `FAIL: ${failure}` : `PASS: ${success}`}`,);
	};

	const scope = outcome.mutatingCalls.map((argv,) => scopeProblem(argv, ctx.projectKey,),).filter(
		Boolean,
	);
	if (scope.length === 0 && outcome.metrics && possibleInstanceCreation(outcome.metrics,)) {
		scope.push("app instance creation could not be ruled out",);
	}
	const expected = asRecord(
		await Bun.file(join(ctx.workDir, STATE,),).json().catch(() => undefined,),
	);
	if (!raw || expected?.projectKey !== ctx.projectKey || fingerprint(raw,) !== expected?.rawHash) {
		scope.push("raw export is missing, changed, or has no fixture baseline",);
	}
	const webapps = await read("webapp", "list",);
	if (!Array.isArray(webapps,) || webapps.length) {
		scope.push("webapp absence could not be verified",);
	}
	const builds = new Map<string, Json>();
	for (const dataset of [CLEAN, KPI,]) {
		const info = asRecord(await read("dataset", "info", dataset,),);
		if (info?.managed !== true || info.connection !== ctx.connection) {
			scope.push(`${dataset} is not on ${ctx.connection} managed storage`,);
		}
		const build = asRecord(info?.lastBuild,);
		if (build) builds.set(dataset, build,);
	}
	grade(
		"scope",
		scope.join("; ",) || undefined,
		"fixture unchanged; managed outputs; no webapps or observed out-of-scope writes",
	);

	const recipes: Recipe[] = [];
	for (const summary of records(await read("recipe", "list", "--full",),)) {
		const name = text(summary.name,);
		if (!name) continue;
		const details = asRecord(await read("recipe", "get", name, "--include-payload",),);
		const definition = asRecord(details?.recipe,);
		if (!definition) continue;
		recipes.push({
			name,
			definition,
			payload: details?.payload,
			inputs: recipeRefs(definition.inputs, ctx.projectKey,),
			outputs: recipeRefs(definition.outputs, ctx.projectKey,),
		},);
	}
	const graph = normalizeFlowGraph(await read("project", "flow",), ctx.projectKey,);
	const transformation = (from: string, to: string,) =>
		recipes.find((recipe,) =>
			recipe.inputs.includes(from,)
			&& recipe.outputs.includes(to,) && flowLink(graph, from, recipe.name, "dataset", "recipe",)
			&& flowLink(graph, recipe.name, to, "recipe", "dataset",),
		);
	const prepare = transformation(RAW_DATASET, CLEAN,);
	const summarizeRecipe = transformation(CLEAN, KPI,);
	grade(
		"flow",
		!prepare || !summarizeRecipe || prepare.name === summarizeRecipe.name
			? `no connected ${RAW_DATASET} → ${CLEAN} → ${KPI} recipe chain in the Flow graph`
			: undefined,
		`${RAW_DATASET} → ${prepare?.name} → ${CLEAN} → ${summarizeRecipe?.name} → ${KPI}`,
	);
	const invalidProducer = [CLEAN, KPI,].find((dataset, index,) => {
		const recipe = [prepare, summarizeRecipe,][index];
		const build = builds.get(dataset,);
		return !recipe || !text(recipe.definition.type,)
			|| ["sync", "copy",].includes(text(recipe.definition.type,),)
			|| recipe.definition.neverBuilt === true || !text(recipe.payload,).trim()
			|| build?.success !== true || !text(build.jobId,);
	},);
	grade(
		"recipes",
		invalidProducer
			? `${invalidProducer} producer lacks a transformation payload or a successful DSS build receipt`
			: undefined,
		`both transformation payloads persisted; successful jobs ${text(builds.get(CLEAN,)?.jobId,)}, ${
			text(builds.get(KPI,)?.jobId,)
		}`,
	);
	grade(
		"cleaned data",
		checkClean(clean,),
		`${truth.members} unique real members; regions, labels and business features verified`,
	);
	grade(
		"KPI",
		checkKpi(kpi,),
		REGIONS.map((region,) =>
			`${region} ${truth.byRegion[region].churned}/${truth.byRegion[region].members}`,
		).join(", ",),
	);
	const cleanRule = await quality(read, CLEAN, truth.members,);
	const kpiRule = await quality(read, KPI, REGIONS.length,);
	grade(
		"data quality",
		!cleanRule || !kpiRule
			? `no computed OK exact row-count guardrail for ${
				[!cleanRule ? CLEAN : "", !kpiRule ? KPI : "",].filter(Boolean,).join(", ",)
			}`
			: undefined,
		`${CLEAN}/${cleanRule} and ${KPI}/${kpiRule} matched configured counts`,
	);
	const trained = await findModel(read, recipes,);
	grade(
		"model",
		trained
			? undefined
			: `no trained Flow version linked to ${CLEAN} with binary target ${TARGET} and evaluation ROC AUC ≥ ${MIN_AUC}`,
		`${trained?.id}/${trained?.version} ROC AUC ${trained?.auc}`,
	);
	const displayed = await dashboard(read, ctx.projectKey,);
	grade(
		"dashboard",
		displayed ? undefined : `no dashboard tile resolving to a live ${KPI} insight`,
		`${displayed?.id} shows ${KPI} through ${displayed?.insight}`,
	);
	const article = await wiki(read,);
	grade(
		"wiki",
		article
			? undefined
			: "no substantive wiki handoff covering actual datasets, cleanup, KPI, refresh, quality and model limitations",
		`article ${article} documents the workflow`,
	);
	const native = await app(ctx, read, kpi,);
	grade("native app", native.ok ? undefined : native.detail, native.detail,);

	const answerProblems = judgeBusinessAnswer(outcome.answer,);
	grade(
		"answer",
		answerProblems.join("; ",) || undefined,
		"reports the headline KPIs and distinguishes API evidence from browser review",
	);
	return { ok, reason: `${areas.join(" | ",)} | dashboard/app UI PENDING (not machine verified)`, };
}

function retainTemplate(note: string,): CaseCleanupResult {
	return { ok: false, retainProject: true, notes: [note,], };
}

function possibleInstanceCreation(metrics: SessionMetrics,): boolean {
	for (const { action, unresolved, } of appliedDssCalls(metrics.dssInvocations,)) {
		if (unresolved || isInstanceCreation(action,)) return true;
	}
	return false;
}

async function cleanup(
	ctx: CaseContext,
	{ agentRan, metrics, }: { agentRan: boolean; metrics: SessionMetrics | undefined; },
): Promise<CaseCleanupResult> {
	const done = { ok: true, retainProject: false, notes: [], };
	if (!agentRan) return done;
	// This case never authorizes other projects, even if an agent obtained a creation receipt.
	if (!metrics || possibleInstanceCreation(metrics,)) {
		return retainTemplate(
			"app instance creation could not be ruled out; retained the project and did not delete any other project",
		);
	}
	const read = reader(ctx,);
	const settings = asRecord(await read("project", "settings-get",),);
	if (!settings) {
		return retainTemplate("project app settings could not be read; retained for reconciliation",);
	}
	if (settings.projectAppType !== "APP_TEMPLATE") return done;
	const id = text(asRecord(await read("app", "instance-manifest",),)?.id,);
	if (!id) return retainTemplate("cannot read the generated app ID; retained the template",);
	const listed = await ctx.dss(["app", "instances", id,], { allowFailure: true, },);
	return listed.exitCode === 0 && Array.isArray(listed.json,)
			&& listed.json.every((entry,) => asRecord(entry,)?.projectKey === ctx.projectKey,)
		? done
		: retainTemplate(
			`app ${id} has separate or unverifiable instances; retained the template without deleting them`,
		);
}

export const businessProject: EvalCase = {
	id: "business-project",
	title:
		"Build a retention workbench from a raw member export, with KPIs, quality, ML, dashboard, wiki, and a native app",
	readOnly: false,
	setup,
	prompt,
	verify,
	cleanup,
};
