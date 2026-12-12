import type { DataikuClient, } from "../client.js";
import { DataikuError, unexpectedResponseError, } from "../errors.js";
import { asRecord, isRecord, } from "../utils/records.js";

/** The six health checks, always reported in this order. */
export type ProjectDoctorCheckId =
	| "recipes"
	| "datasets"
	| "scenarios"
	| "apps"
	| "models"
	| "schemas";
export type ProjectDoctorStatus = "ok" | "issues" | "partial" | "unavailable";
export type ProjectDoctorCheckStatus = ProjectDoctorStatus | "not_applicable";
export type ProjectDoctorObjectType =
	| "recipe"
	| "dataset"
	| "scenario"
	| "saved_model"
	| "app_manifest";

export interface ProjectDoctorObjectRef {
	type: ProjectDoctorObjectType;
	id: string;
	projectKey?: string;
}

export type ProjectDoctorIssueCode =
	| "recipe_input_missing"
	| "recipe_output_missing"
	| "dataset_missing"
	| "scenario_last_run_failed"
	| "scenario_build_target_missing"
	| "app_reference_invalid"
	| "app_reference_missing"
	| "model_stale"
	| "schema_out_of_date";

export interface ProjectDoctorIssue {
	code: ProjectDoctorIssueCode;
	severity: "error" | "warning";
	object: ProjectDoctorObjectRef;
	message: string;
	/** Only facts relevant to the verdict; no raw settings, logs, schemas or error bodies. */
	evidence: Record<string, unknown>;
	/** Full runnable command argv, each starting with `dss`. */
	next: string[][];
}

export type ProjectDoctorUnverifiedReason =
	| DataikuError["category"]
	| "cap_reached"
	| "no_evidence"
	| "lookup_incomplete";

export interface ProjectDoctorUnverified {
	object?: ProjectDoctorObjectRef;
	/** A public route template, never a request URL or a server error message. */
	read?: string;
	reason: ProjectDoctorUnverifiedReason;
	httpStatus?: number;
	detail?: string;
}

export interface ProjectDoctorCheck {
	id: ProjectDoctorCheckId;
	status: ProjectDoctorCheckStatus;
	/** False if coverage is incomplete, even when confirmed issues take status precedence. */
	complete: boolean;
	total: number;
	checked: number;
	notApplicable?: number;
	issues: ProjectDoctorIssue[];
	unverified: ProjectDoctorUnverified[];
	omittedIssues?: number;
	omittedUnverified?: number;
}

export interface ProjectDoctorSummary {
	checks: number;
	ok: number;
	issues: number;
	partial: number;
	unavailable: number;
	notApplicable: number;
	issueCount: number;
	errorCount: number;
	warningCount: number;
}

export interface ProjectDoctorResult {
	projectKey: string;
	status: ProjectDoctorStatus;
	summary: ProjectDoctorSummary;
	checks: ProjectDoctorCheck[];
	limits: { maxItemsPerCheck: number; concurrency: number; };
}

type Row = Record<string, unknown>;
type Read<T,> = { value: T; failure?: never; } | {
	value?: never;
	failure: ProjectDoctorUnverified;
};
type ReadRows = Read<Row[]>;

interface Reader {
	project(): Promise<Row>;
	get<T,>(
		path: string,
		template: string,
		decode: (raw: unknown,) => T | undefined,
		object?: ProjectDoctorObjectRef,
	): Promise<Read<T>>;
}
const MAX_ITEMS = 50;
const RECENT_RUNS = 5;
const CONCURRENCY = 4;
const REPORT_TIMEOUT_MS = 15_000;
const READ_TIMEOUT_MS = 3_000;

class Check {
	total = 0;
	checked = 0;
	notApplicable = 0;
	unavailable = false;
	errors = 0;
	warnings = 0;
	private omittedIssues = 0;
	private omittedUnverified = 0;
	private readonly issues: ProjectDoctorIssue[] = [];
	private readonly unverified: ProjectDoctorUnverified[] = [];

	constructor(readonly id: ProjectDoctorCheckId,) {}

	issue(issue: ProjectDoctorIssue,): void {
		if (issue.severity === "error") this.errors += 1;
		else this.warnings += 1;
		if (this.issues.length < MAX_ITEMS) this.issues.push(issue,);
		else this.omittedIssues += 1;
	}

	unknown(failure: ProjectDoctorUnverified,): void {
		if (this.unverified.length < MAX_ITEMS) this.unverified.push(failure,);
		else this.omittedUnverified += 1;
	}

	get complete(): boolean {
		return this.unverified.length === 0;
	}

	limit<T,>(items: T[],): T[] {
		if (items.length <= MAX_ITEMS) return items;
		this.unknown({
			reason: "cap_reached",
			detail: `${items.length - MAX_ITEMS} items beyond the per-check read limit.`,
		},);
		return items.slice(0, MAX_ITEMS,);
	}

	result(): ProjectDoctorCheck {
		return {
			id: this.id,
			status: this.issues.length > 0 ? "issues" : this.unavailable ? "unavailable" : !this.complete
				? "partial"
				: this.total === 0
				? "not_applicable"
				: "ok",
			complete: this.complete,
			total: this.total,
			checked: this.checked,
			...(this.notApplicable > 0 ? { notApplicable: this.notApplicable, } : {}),
			issues: this.issues,
			unverified: this.unverified,
			...(this.omittedIssues > 0 ? { omittedIssues: this.omittedIssues, } : {}),
			...(this.omittedUnverified > 0 ? { omittedUnverified: this.omittedUnverified, } : {}),
		};
	}
}

// Read the actual DSS documents, not permissively parsed SDK return values:
// absence can only be verified with a usable inventory. No raw error leaks.
function doctorReader(client: DataikuClient, projectKey: string,): Reader {
	const root = `/public/api/projects/${encodeURIComponent(projectKey,)}`;
	const deadline = performance.now() + REPORT_TIMEOUT_MS;
	return {
		project: async (): Promise<Row> => {
			const details = asRecord(
				await client.get(`${root}/`, { timeoutMs: READ_TIMEOUT_MS, noRetry: true, },),
			);
			if (!details) throw unexpectedResponseError("project doctor: expected a project object",);
			return details;
		},
		get: async <T,>(
			path: string,
			template: string,
			decode: (raw: unknown,) => T | undefined,
			object?: ProjectDoctorObjectRef,
		): Promise<Read<T>> => {
			const read = `GET /projects/{projectKey}${template}`;
			const timeoutMs = Math.floor(Math.min(READ_TIMEOUT_MS, deadline - performance.now(),),);
			if (timeoutMs <= 0) {
				return {
					failure: { object, read, reason: "cap_reached", detail: "Report time budget expired.", },
				};
			}
			try {
				const value = decode(await client.get(`${root}${path}`, { timeoutMs, noRetry: true, },),);
				return value === undefined
					? { failure: { object, read, reason: "unexpected_response", }, }
					: { value, };
			} catch (error) {
				if (!(error instanceof DataikuError)) throw error;
				return {
					failure: {
						object,
						read,
						reason: error.category,
						...(error.status > 0 ? { httpStatus: error.status, } : {}),
					},
				};
			}
		},
	};
}

async function mapReads<T, R,>(items: T[], run: (item: T,) => Promise<R>,): Promise<R[]> {
	const results: R[] = [];
	let next = 0;
	await Promise.all(Array.from({ length: Math.min(CONCURRENCY, items.length,), }, async () => {
		while (next < items.length) {
			const index = next++;
			results[index] = await run(items[index],);
		}
	},),);
	return results;
}

// Never put a server-supplied flag, path segment or arbitrary text in generated argv.
function identifier(value: unknown,): value is string {
	return typeof value === "string" && value.length <= 256
		&& /^[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(value,);
}

function rows(raw: unknown,): Row[] | undefined {
	return Array.isArray(raw,) && raw.every(isRecord,) ? raw : undefined;
}

const inventory = (key: string,) => (raw: unknown,): Row[] | undefined => {
	const list = rows(raw,);
	return list?.every((row,) => identifier(row[key],),) ? list : undefined;
};

const compareIds = (a: string, b: string,): number => (a < b ? -1 : a > b ? 1 : 0);

function ordered(list: Row[], key: string,): Row[] {
	return list.sort((a, b,) => compareIds(a[key] as string, b[key] as string,),);
}

function argv(projectKey: string, ...words: string[]): string[] {
	return ["dss", ...words, `--project-key=${projectKey}`,];
}

const DATASET_RECIPES: Readonly<Record<string, true>> = {
	shaker: true,
	join: true,
	fuzzyjoin: true,
	geojoin: true,
	grouping: true,
	window: true,
	sync: true,
	distinct: true,
	sort: true,
	topn: true,
	vstack: true,
	split: true,
	sampling: true,
	pivot: true,
	sql_query: true,
};

const TYPE_INVENTORY = {
	DATASET: "datasets",
	FOLDER: "folders",
	MANAGED_FOLDER: "folders",
	SAVED_MODEL: "savedModels",
	MODEL_EVALUATION_STORE: "stores",
	STREAMING_ENDPOINT: "streaming",
} as const;

type Inventory = typeof TYPE_INVENTORY[keyof typeof TYPE_INVENTORY];
function inventoryFor(type: unknown,): Inventory | undefined {
	if (typeof type !== "string") return undefined;
	const normalized = type.toUpperCase();
	return Object.hasOwn(TYPE_INVENTORY, normalized,)
		? TYPE_INVENTORY[normalized as keyof typeof TYPE_INVENTORY]
		: undefined;
}

interface Ref {
	id: string;
	role: string;
	direction: "input" | "output" | "build";
	inventory?: Inventory;
}

function recipeRefs(recipe: Row,): Ref[] | undefined {
	const type = typeof recipe.type === "string" ? recipe.type.toLowerCase() : "";
	const refs: Ref[] = [];
	for (const direction of ["input", "output",] as const) {
		const roles = asRecord(recipe[`${direction}s`],);
		if (!roles) return undefined;
		for (const [role, binding,] of Object.entries(roles,)) {
			if (!identifier(role,)) return undefined;
			const items = rows(asRecord(binding,)?.items,);
			if (!items) return undefined;
			for (const item of items) {
				if (!identifier(item.ref,)) return undefined;
				const explicitType = item.type ?? item.targetType ?? item.objectType;
				const kind = inventoryFor(explicitType,)
					?? (explicitType === undefined && role === "evaluationStore" ? "stores" : undefined)
					?? (explicitType === undefined && DATASET_RECIPES[type] === true ? "datasets" : undefined);
				refs.push({ id: item.ref, role, direction, inventory: kind, },);
			}
		}
	}
	return refs;
}

type InventoryData = Record<Inventory, { ids: Set<string>; failure?: ProjectDoctorUnverified; }>;

function indexInventory(list: ReadRows, key: string,): InventoryData[Inventory] {
	const ids = new Set<string>();
	for (const row of list.value ?? []) {
		ids.add(row[key] as string,);
		if (key === "id" && identifier(row.name,)) ids.add(row.name,);
	}
	return { ids, failure: list.failure, };
}

interface RefSource {
	object: ProjectDoctorObjectRef;
	refs?: Ref[];
	failure?: ProjectDoctorUnverified;
}

async function checkRefs(
	pk: string,
	reader: Reader,
	inventories: InventoryData,
	recipeSources: RefSource[],
	buildSources: RefSource[],
	recipes: Check,
	datasets: Check,
	scenarios: Check,
): Promise<void> {
	const sources = [...recipeSources, ...buildSources,];
	const projectPrefix = `${pk}.`;
	const allInventories = Object.values(inventories,);
	const isForeign = (name: string,): boolean =>
		name.includes(".",) && !name.startsWith(projectPrefix,)
		&& !allInventories.some(({ ids, },) => ids.has(name,),);
	const foreign = sources.some((source,) => source.refs?.some((ref,) => isForeign(ref.id,),),)
		? await reader.get("/datasets/?foreign=true", "/datasets/?foreign=true", inventory("name",),)
		: undefined;
	const foreignIds = new Set<string>();
	for (const row of foreign?.value ?? []) {
		if (identifier(row.projectKey,)) foreignIds.add(`${row.projectKey}.${String(row.name,)}`,);
	}
	const foundDatasets = new Set<string>();
	const unverifiedDatasets = new Set<string>();
	const missingDatasets = new Map<string, { object: ProjectDoctorObjectRef; role: string; }>();
	for (const source of sources) {
		const recipe = source.object.type === "recipe";
		const check = recipe ? recipes : scenarios;
		if (!source.refs) {
			const failure = source.failure
				?? {
					object: source.object,
					reason: "unexpected_response" as const,
					detail: "Declared dependencies could not be decoded.",
				};
			check.unknown(failure,);
			datasets.unknown(failure,);
			continue;
		}
		let verified = true;
		for (const ref of source.refs) {
			const local = ref.id.startsWith(projectPrefix,) ? ref.id.slice(projectPrefix.length,) : ref.id;
			const scoped = isForeign(ref.id,);
			const list = ref.inventory === undefined ? undefined : inventories[ref.inventory];
			const known = scoped
				? (!ref.inventory || ref.inventory === "datasets") && foreignIds.has(ref.id,)
				: list
				? list.ids.has(local,)
				: allInventories.some(({ ids, },) => ids.has(local,),);
			if (known) {
				if (
					scoped
					|| ((!ref.inventory || ref.inventory === "datasets") && inventories.datasets.ids.has(local,))
				) {
					foundDatasets.add(scoped ? ref.id : local,);
				}
				continue;
			}
			// Foreign listings may be permission-filtered. Untyped references
			// can be knowledge banks or plugin-specific objects, not datasets.
			if (scoped || !list || list.failure) {
				const failure = (scoped ? foreign?.failure : list?.failure ?? (!list
					? allInventories.find((entry,) => entry.failure !== undefined,)?.failure
					: undefined))
					?? { reason: "lookup_incomplete" as const, };
				const unknown = {
					...failure,
					object: source.object,
					detail: `Could not verify ${ref.direction} reference ${ref.id}.`,
				};
				if (recipe || ref.inventory !== "datasets") check.unknown(unknown,);
				if (ref.inventory === "datasets" || !ref.inventory) datasets.unknown(unknown,);
				if (ref.inventory === "datasets") unverifiedDatasets.add(scoped ? ref.id : local,);
				verified = false;
				continue;
			}
			if (ref.inventory === "datasets" && !missingDatasets.has(local,)) {
				missingDatasets.set(local, { object: source.object, role: ref.role, },);
			}
			if (!recipe && ref.inventory === "datasets") continue;
			check.issue({
				code: recipe
					? ref.direction === "input" ? "recipe_input_missing" : "recipe_output_missing"
					: "scenario_build_target_missing",
				severity: "error",
				object: source.object,
				message:
					`The declared ${ref.direction} reference is absent from the project's ${ref.inventory} listing. Restore the dependency or repoint the definition to the intended existing object.`,
				evidence: { ref: ref.id, role: ref.role, inventory: ref.inventory, },
				next: [argv(pk, recipe ? "recipe" : "scenario", "get", source.object.id,),],
			},);
		}
		if (recipe && verified) recipes.checked += 1;
	}
	datasets.checked = foundDatasets.size + missingDatasets.size;
	datasets.total = datasets.checked + unverifiedDatasets.size;
	for (const [id, source,] of missingDatasets) {
		datasets.issue({
			code: "dataset_missing",
			severity: "error",
			object: { type: "dataset", id, },
			message:
				"The declared dataset is absent from the project's dataset listing. Restore it or update the referring recipe or scenario to point to the intended dataset.",
			evidence: { referencedBy: source.object, role: source.role, },
			next: [argv(pk, "dataset", "list",), argv(pk, source.object.type, "get", source.object.id,),],
		},);
	}
}

async function scenarioSources(
	pk: string,
	reader: Reader,
	list: Row[],
	check: Check,
): Promise<RefSource[]> {
	check.total = list.length;
	const reads = await mapReads(check.limit(ordered(list, "id",),), async (row,) => {
		const id = row.id as string;
		const object = { type: "scenario" as const, id, };
		const path = `/scenarios/${encodeURIComponent(id,)}`;
		// DSS 15.3's onlyFinishedRuns filter can hide FAILED runs. Inspect
		// unfiltered history so an active retry cannot mask the last failure.
		const runs = await reader.get(
			`${path}/get-last-runs/?limit=${RECENT_RUNS}`,
			"/scenarios/{scenarioId}/get-last-runs/",
			rows,
			object,
		);
		const definition = await reader.get(`${path}/`, "/scenarios/{scenarioId}/", asRecord, object,);
		return { object, runs, definition, };
	},);
	return reads.map(({ object, runs, definition, },): RefSource => {
		const latest = runs.value?.find(run => {
			const status = asRecord(run.result,)?.outcome;
			return status !== "ABORTED" && status !== "RUNNING"
				&& !(status === undefined && run.end === 0);
		},);
		const outcome = asRecord(latest?.result,)?.outcome;
		if (runs.failure) check.unknown(runs.failure,);
		else if (!latest && runs.value.length >= RECENT_RUNS) {
			check.unknown({
				object,
				reason: "cap_reached",
				detail: "No completed scenario result within the recent history window.",
			},);
		} else if (latest && outcome !== "SUCCESS" && outcome !== "WARNING" && outcome !== "FAILED") {
			check.unknown({
				object,
				reason: "no_evidence",
				detail: "DSS did not report a recognized finished-run outcome.",
			},);
		} else {
			check.checked += 1;
			if (outcome === "FAILED") {
				const runId = identifier(latest?.runId,) ? latest.runId : undefined;
				check.issue({
					code: "scenario_last_run_failed",
					severity: "error",
					object,
					message:
						"The latest finished scenario run failed. Inspect the failed step and its log, then fix the cause before rerunning.",
					evidence: {
						outcome,
						...(runId ? { runId, } : {}),
						...(typeof latest?.start === "number" && Number.isFinite(latest.start,)
							? { start: latest.start, }
							: {}),
						...(typeof latest?.end === "number" && Number.isFinite(latest.end,)
							? { end: latest.end, }
							: {}),
					},
					next: runId
						? [
							argv(pk, "scenario", "get-run", object.id, runId,),
							argv(pk, "scenario", "log", object.id, runId,),
						]
						: [argv(pk, "scenario", "last-runs", object.id, `--limit=${RECENT_RUNS}`,),],
				},);
			}
		}
		if (definition.failure) return { object, failure: definition.failure, };
		const rawSteps = asRecord(definition.value.params,)?.steps;
		const steps = rawSteps === undefined ? [] : rows(rawSteps,);
		if (!steps) return { object, };
		const refs: Ref[] = [];
		for (const step of steps) {
			if (step.type !== "build_flowitem") continue;
			const builds = rows(asRecord(step.params,)?.builds,);
			if (!builds) return { object, };
			for (const item of builds) {
				if (
					!identifier(item.itemId,) || (item.projectKey !== undefined && !identifier(item.projectKey,))
				) return { object, };
				const id = item.projectKey && item.projectKey !== pk
					? `${String(item.projectKey,)}.${item.itemId}`
					: item.itemId;
				refs.push({
					id,
					inventory: inventoryFor(item.type,),
					direction: "build",
					role: identifier(step.id,) ? step.id : "build_flowitem",
				},);
			}
		}
		return { object, refs, };
	},);
}

function appRef(value: unknown,): value is string {
	return typeof value === "string" && value.trim().length > 0 && value.length <= 256;
}

async function checkApps(
	pk: string,
	reader: Reader,
	details: Row,
	scenarios: ReadRows,
	folders: ReadRows,
	check: Check,
): Promise<void> {
	if (details.projectAppType !== "APP_TEMPLATE" && details.projectAppType !== "APP_INSTANCE") return;
	check.total = 1;
	const object = { type: "app_manifest" as const, id: pk, };
	const manifest = await reader.get("/app-manifest", "/app-manifest", asRecord, object,);
	if (manifest.failure) {
		check.unavailable = true;
		check.unknown(manifest.failure,);
		return;
	}
	const sections = manifest.value.homepageSections === undefined
		? []
		: rows(manifest.value.homepageSections,);
	if (!sections) {
		check.unknown({
			object,
			reason: "unexpected_response",
			detail: "App homepage sections could not be decoded.",
		},);
		return;
	}
	const scenarioIds = new Set(scenarios.value?.map((row,) => row.id,),);
	const folderIds = new Set(folders.value?.map((row,) => row.id,),);
	let variables: Read<Set<string>> | undefined;
	const inspect = (
		kind: "scenario" | "folder" | "variable",
		value: unknown,
		path: string,
	): void => {
		const malformed = !appRef(value,);
		const failure = kind === "scenario"
			? scenarios.failure
			: kind === "folder"
			? folders.failure
			: variables?.failure;
		const exists = kind === "scenario" ? scenarioIds.has(value,) : kind === "folder"
			? folderIds.has(value,)
			: typeof value === "string" && variables?.value?.has(value,);
		if (!malformed && failure) {
			check.unknown({ ...failure, object, detail: `Could not verify ${kind} at ${path}.`, },);
			return;
		}
		if (exists && !malformed) return;
		check.issue({
			code: malformed ? "app_reference_invalid" : "app_reference_missing",
			severity: "error",
			object,
			message: malformed
				? `Set the tile's ${kind} reference to a non-empty identifier for the intended object.`
				: `The tile's ${kind} reference is absent from the inventory. Restore the target or repoint the tile to the intended object.`,
			evidence: {
				path,
				kind,
				dssCode: malformed ? "INVALID_REFERENCE_VALUE" : kind === "scenario"
					? "MISSING_SCENARIO"
					: kind === "folder"
					? "MISSING_FOLDER"
					: "MISSING_VARIABLE",
				...(malformed ? {} : { value, }),
			},
			next: [argv(pk, "app", "validate-manifest",),],
		},);
	};
	for (const [si, section,] of sections.entries()) {
		const tiles = rows(section.tiles,);
		if (!tiles) {
			check.unknown({
				object,
				reason: "unexpected_response",
				detail: `Tiles in homepage section ${si} could not be decoded.`,
			},);
			continue;
		}
		for (const [ti, tile,] of tiles.entries()) {
			const path = `$["homepageSections"][${si}]["tiles"][${ti}]`;
			if (tile.type === "SCENARIO_RUN") inspect("scenario", tile.scenarioId, `${path}["scenarioId"]`,);
			if (tile.type === "DOWNLOAD_MANAGED_FOLDER_FILE") {
				inspect("folder", tile.folderId, `${path}["folderId"]`,);
				if (typeof tile.itemPath !== "string" || tile.itemPath.trim() === "") {
					check.issue({
						code: "app_reference_invalid",
						severity: "error",
						object,
						message: "Set itemPath to the intended file inside the selected managed folder.",
						evidence: {
							path: `${path}["itemPath"]`,
							kind: "folder_file",
							dssCode: "INVALID_REFERENCE_VALUE",
						},
						next: [argv(pk, "app", "instance-manifest",),],
					},);
				}
			}
			if (tile.type !== "PROJECT_VARIABLES_EDIT") continue;
			const params = rows(tile.params,);
			if (!params || params.length === 0) {
				check.issue({
					code: "app_reference_invalid",
					severity: "error",
					object,
					message:
						"Give the variable editor at least one valid project variable binding, or remove the tile.",
					evidence: { path: `${path}["params"]`, kind: "variable", dssCode: "INVALID_REFERENCE_VALUE", },
					next: [argv(pk, "app", "instance-manifest",),],
				},);
				continue;
			}
			if (params.some((p,) => appRef(p.name,),) && !variables) {
				variables = await reader.get("/variables/", "/variables/", (raw,) => {
					const settings = asRecord(raw,);
					const standard = asRecord(settings?.standard,);
					const local = asRecord(settings?.local,);
					return standard && local
						? new Set([...Object.keys(standard,), ...Object.keys(local,),],)
						: undefined;
				}, object,);
			}
			for (const [pi, param,] of params.entries()) {
				inspect("variable", param.name, `${path}["params"][${pi}]["name"]`,);
			}
		}
	}
	if (check.complete) check.checked = 1;
}

function versionTime(version: Row,): number | undefined {
	const value = version.createdOn ?? version.trainDate;
	return typeof value === "number" && Number.isFinite(value,) && value > 0 ? value : undefined;
}

async function checkModels(pk: string, reader: Reader, list: Row[], check: Check,): Promise<void> {
	check.total = list.length;
	const reads = await mapReads(check.limit(ordered(list, "id",),), async (model,) => {
		const id = model.id as string;
		const object = { type: "saved_model" as const, id, };
		const versions = await reader.get(
			`/savedmodels/${encodeURIComponent(id,)}/versions`,
			"/savedmodels/{savedModelId}/versions",
			inventory("id",),
			object,
		);
		return { model, object, versions, };
	},);
	for (const { model, object, versions, } of reads) {
		if (versions.failure) {
			check.unknown(versions.failure,);
			continue;
		}
		const active = versions.value.filter((v,) => v.active === true,);
		const declared = versions.value.find((v,) => v.id === model.activeVersion,);
		const current = active.length === 1
				&& (model.activeVersion === undefined || model.activeVersion === null || declared === active[0])
			? active[0]
			: active.length === 0 && declared?.active !== false
			? declared
			: undefined;
		if (!current) {
			check.unknown({
				object,
				reason: "no_evidence",
				detail: "DSS did not identify one consistent active version.",
			},);
			continue;
		}
		const activeTime = versionTime(current,);
		let newer: Row | undefined;
		let newerTime = activeTime ?? 0;
		let incomplete = false;
		for (const version of versions.value) {
			if (version === current) continue;
			const time = versionTime(version,);
			if (time === undefined || activeTime === undefined) incomplete = true;
			else if (time > newerTime) {
				newer = version;
				newerTime = time;
			}
		}
		if (incomplete) {
			check.unknown({
				object,
				reason: "no_evidence",
				detail: "DSS did not report comparable version creation timestamps.",
			},);
		}
		if (newer || !incomplete) check.checked += 1;
		if (!newer) continue;
		check.issue({
			code: "model_stale",
			severity: "warning",
			object,
			message:
				"The active saved-model version predates another listed version. Compare the versions and activate a validated newer version only if the older choice was unintended.",
			evidence: {
				activeVersion: current.id,
				activeCreatedOn: activeTime,
				newerVersion: newer.id,
				newerCreatedOn: newerTime,
			},
			next: [argv(pk, "saved-model", "list-versions", object.id,),],
		},);
	}
}

async function checkSchemas(pk: string, reader: Reader, list: Row[], check: Check,): Promise<void> {
	const candidates = list.filter(({ type, },) =>
		typeof type === "string" && DATASET_RECIPES[type] === true && type !== "sql_query",
	);
	for (const recipe of list) {
		if (typeof recipe.type !== "string") {
			check.unknown({
				object: { type: "recipe", id: recipe.name as string, },
				reason: "no_evidence",
				detail: "Recipe type is not available.",
			},);
		}
	}
	check.total = candidates.length;
	check.notApplicable = list.length - candidates.length;
	const reads = await mapReads(check.limit(ordered(candidates, "name",),), async (recipe,) => {
		const object = { type: "recipe" as const, id: recipe.name as string, };
		const schemas = await reader.get(
			`/recipes/${encodeURIComponent(object.id,)}/schema-update`,
			"/recipes/{recipeName}/schema-update",
			(raw,) => rows(asRecord(raw,)?.computables,),
			object,
		);
		return { object, schemas, };
	},);
	for (const { object, schemas, } of reads) {
		if (schemas.failure) {
			check.unknown(schemas.failure,);
			continue;
		}
		const outputs: Array<
			{ dataset: string; incompatibilityCount: number; previousSchemaWasEmpty: boolean; }
		> = [];
		let outputCount = 0;
		let incomplete = false;
		for (const update of schemas.value) {
			const count = Array.isArray(update.incompatibilities,) ? update.incompatibilities.length : 0;
			const columns = rows(asRecord(update.newSchema,)?.columns,);
			const empty = update.previousSchemaWasEmpty === true;
			if (
				update.type !== "DATASET" || !identifier(update.datasetName,) || !columns
				|| (update.incompatibilities !== undefined && !Array.isArray(update.incompatibilities,))
			) {
				incomplete = true;
				continue;
			}
			if (count > 0 || (empty && columns.length > 0)) {
				outputCount += 1;
				if (outputs.length < 5) {
					outputs.push({
						dataset: update.datasetName,
						incompatibilityCount: count,
						previousSchemaWasEmpty: empty,
					},);
				}
			}
		}
		if (incomplete) {
			check.unknown({
				object,
				reason: "unexpected_response",
				detail: "Some output schema comparisons could not be decoded.",
			},);
		} else check.checked += 1;
		if (outputCount === 0) continue;
		check.issue({
			code: "schema_out_of_date",
			severity: "warning",
			object,
			message:
				"DSS reports that a visual recipe's stored output schema differs from its computed schema. Preview the changes, then reconcile the recipe or apply the intended schema update.",
			evidence: { outputCount, outputs, },
			next: [
				argv(pk, "recipe", "update-schema", object.id, "--dry-run",),
				argv(pk, "dataset", "schema", outputs[0].dataset,),
			],
		},);
	}
}

function unavailable(check: Check, failure: ProjectDoctorUnverified,): void {
	check.unavailable = true;
	check.unknown(failure,);
}

/** Internal project doctor implementation; use projects.doctor() from the SDK. */
export async function runProjectDoctor(
	client: DataikuClient,
	pk: string,
): Promise<ProjectDoctorResult> {
	const reader = doctorReader(client, pk,);
	const project = await reader.project();
	const recipes = new Check("recipes",);
	const datasets = new Check("datasets",);
	const scenarios = new Check("scenarios",);
	const apps = new Check("apps",);
	const models = new Check("models",);
	const schemas = new Check("schemas",);
	const [recipeList, datasetList, scenarioList, folderList, modelList, storeList, streamList,] =
		await mapReads(
			[
				"/recipes/",
				"/datasets/",
				"/scenarios/",
				"/managedfolders/",
				"/savedmodels/",
				"/evaluationstores/",
				"/streamingendpoints/",
			],
			(path,) =>
				reader.get(
					path,
					path,
					inventory(path === "/recipes/" || path === "/datasets/" ? "name" : "id",),
				),
		);
	const inventories: InventoryData = {
		datasets: indexInventory(datasetList, "name",),
		folders: indexInventory(folderList, "id",),
		savedModels: indexInventory(modelList, "id",),
		stores: indexInventory(storeList, "id",),
		streaming: indexInventory(streamList, "id",),
	};
	const sources: RefSource[] = [];
	if (recipeList.failure) {
		unavailable(recipes, recipeList.failure,);
		unavailable(schemas, recipeList.failure,);
		datasets.unknown(recipeList.failure,);
	} else {
		recipes.total = recipeList.value.length;
		const pending: ProjectDoctorObjectRef[] = [];
		for (const recipe of ordered(recipeList.value, "name",)) {
			const object = { type: "recipe" as const, id: recipe.name as string, };
			const refs = recipeRefs(recipe,);
			if (refs) sources.push({ object, refs, },);
			else pending.push(object,);
		}
		if (pending.length > MAX_ITEMS) {
			datasets.unknown({ reason: "cap_reached", detail: "Some recipe definitions were not read.", },);
		}
		const fetched = await mapReads(recipes.limit(pending,), async (object,): Promise<RefSource> => {
			const definition = await reader.get(
				`/recipes/${encodeURIComponent(object.id,)}`,
				"/recipes/{recipeName}",
				(raw,) => asRecord(asRecord(raw,)?.recipe,),
				object,
			);
			return definition.failure
				? { object, failure: definition.failure, }
				: { object, refs: recipeRefs(definition.value,), };
		},);
		for (const source of fetched) sources.push(source,);
	}
	let targets: RefSource[] = [];
	if (scenarioList.failure) {
		unavailable(scenarios, scenarioList.failure,);
		datasets.unknown(scenarioList.failure,);
	} else {
		if (scenarioList.value.length > MAX_ITEMS) {
			datasets.unknown({
				reason: "cap_reached",
				detail: "Some scenario build steps were not read.",
			},);
		}
		targets = await scenarioSources(pk, reader, scenarioList.value, scenarios,);
	}
	if (datasetList.failure) unavailable(datasets, datasetList.failure,);
	await checkRefs(pk, reader, inventories, sources, targets, recipes, datasets, scenarios,);
	await checkApps(pk, reader, project, scenarioList, folderList, apps,);
	if (modelList.failure) unavailable(models, modelList.failure,);
	else await checkModels(pk, reader, modelList.value, models,);
	if (recipeList.value) await checkSchemas(pk, reader, recipeList.value, schemas,);
	const all = [recipes, datasets, scenarios, apps, models, schemas,];
	const checks = all.map((check,) => check.result(),);
	const count = (status: ProjectDoctorCheckStatus,): number =>
		checks.filter((check,) => check.status === status,).length;
	const errorCount = all.reduce((n, check,) => n + check.errors, 0,);
	const warningCount = all.reduce((n, check,) => n + check.warnings, 0,);
	const summary = {
		checks: checks.length,
		ok: count("ok",),
		issues: count("issues",),
		partial: count("partial",),
		unavailable: count("unavailable",),
		notApplicable: count("not_applicable",),
		issueCount: errorCount + warningCount,
		errorCount,
		warningCount,
	};
	const status = summary.issues > 0
		? "issues"
		: summary.unavailable > 0 && summary.unavailable + summary.notApplicable === checks.length
		? "unavailable"
		: summary.partial + summary.unavailable > 0
		? "partial"
		: "ok";
	return {
		projectKey: pk,
		status,
		summary,
		checks,
		limits: { maxItemsPerCheck: MAX_ITEMS, concurrency: CONCURRENCY, },
	};
}
