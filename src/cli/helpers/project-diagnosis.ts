import type { DataikuClient, } from "../../client.js";
import { DataikuError, } from "../../errors.js";
import { requirePathSegment, } from "../../resources/base.js";
import type { EnvironmentReport, } from "../../resources/environment.js";
import {
	type ProjectDoctorIssue,
	type ProjectDoctorUnverified,
	runProjectDoctor,
} from "../../resources/project-doctor.js";
import { asRecord, } from "../../utils/records.js";
import {
	DIAGNOSIS_INPUT_LIMIT,
	hasUsefulScenarioFailureMessage,
	isCommandSafeId,
} from "../result-shapes.js";
import { reviewedDiagnosis, } from "./diagnosis-output.js";
import {
	type EvidenceGapReason,
	evidenceGapReason,
	locateRunFailure,
} from "./scenario-failure.js";

const LIMITS = {
	failures: 3,
	datasets: 6,
	inputsPerFailure: DIAGNOSIS_INPUT_LIMIT,
	payloadCharsPerFailure: 4_000,
	schemaColumnsPerInput: 50,
	textChars: 600,
	unverifiedPerCheck: 3,
} as const;
const READ_OPTIONS = { noRetry: true, timeoutMs: 3_000, } as const;
type Row = Record<string, unknown>;

function text(value: unknown, limit: number = LIMITS.textChars,): string | undefined {
	return typeof value === "string" && value.trim() !== "" ? value.slice(0, limit,) : undefined;
}

/** Explicit column errors; a bare Python KeyError can also come from an ordinary dict. */
function columnError(message: string | undefined, payload: unknown,) {
	if (!message) return {};
	const column =
		/\b(?:no such column|unknown column)\s*[:=]?\s*[`'"]([^`'"\r\n]{1,200})[`'"]|\bcolumn\s+[`'"]([^`'"\r\n]{1,200})[`'"]\s+(?:does not exist|not found)\b/i
			.exec(message,);
	if (column) return { column: column[1] ?? column[2], };
	const sqlite = /\bno such column:\s*([a-z_]\w{0,199})(?![\w.])/i.exec(message,);
	if (sqlite) return { column: sqlite[1], };
	// DSS also wraps pandas exceptions as `... <class 'KeyError'>: Column not found: name`.
	const missing = /\bColumn not found:\s*([a-z_]\w{0,199})\s*$/i.exec(message,);
	if (missing) return { column: missing[1], };
	const keyError = /\bKeyError:\s*['"]([^'"\r\n]{1,200})['"]/.exec(message,);
	if (!keyError) return {};
	const errorType = "KeyError";
	const errorKey = keyError[1];
	const columnPrefix = "Column not found: ";
	if (errorKey.startsWith(columnPrefix,)) {
		return { errorType, column: errorKey.slice(columnPrefix.length,), };
	}
	if (
		typeof payload === "string" && /\b(?:get_dataframe|groupby)\s*\(/.test(payload,)
		&& (payload.includes(`["${errorKey}"]`,) || payload.includes(`['${errorKey}']`,))
	) {
		return { errorType, errorKey, column: errorKey, columnEvidence: "dataframe_payload_lookup", };
	}
	return { errorType, errorKey, };
}

function projectEnvironmentEvidence(report: EnvironmentReport | undefined,) {
	const checks = report?.permissions.data?.checks;
	const version = report?.version.data;
	const compute = report?.compute.data;
	const license = report?.license.data;
	const rawDefaults = report?.project.data?.defaults;
	const defaults = rawDefaults && {
		python: rawDefaults.python,
		r: rawDefaults.r,
		container: rawDefaults.container,
	};
	const summarizeCompute = (settings: NonNullable<typeof compute>["container"],) =>
		settings && {
			enabled: settings.enabled,
			configCount: settings.executionConfigs?.length,
			configNames: settings.executionConfigs?.slice(0, 3,).map(({ name, },) => name,),
		};
	return {
		version: {
			status: report?.version.status ?? "unknown",
			dssVersion: version?.dssVersion,
			dssApiVersion: version?.dssApiVersion,
			...(version && !version.dssVersion ? { observedVersions: version.observedVersions, } : {}),
		},
		compute: {
			status: report?.compute.status ?? "unknown",
			access: checks?.["readGeneralSettings"] ?? "unknown",
			container: summarizeCompute(compute?.container,),
			spark: summarizeCompute(compute?.spark,),
			projectDefault: defaults?.container,
		},
		license: {
			status: report?.license.status ?? "unknown",
			access: checks?.["readLicenseStatus"] ?? "unknown",
			...(license ? license : {}),
		},
		capabilities: {
			userProfile: report?.identity.data?.userProfile,
			readAccess: Object.fromEntries([
				"readProject",
				"readProjectSettings",
				"listConnectionNames",
				"readAdminConnections",
				"readCodeEnvs",
				"readGeneralSettings",
				"readLicenseStatus",
			].map((check,) => [check, checks?.[check] ?? "unknown",],),),
			codeEnvs: {
				status: report?.codeEnvs.status ?? "unknown",
				reportedCount: report?.codeEnvs.data?.length,
			},
			projectDefaults: defaults,
			connectionAccess: report?.connections.data?.access,
		},
	};
}

function datasetConnection(dataset: Row | undefined,) {
	const params = asRecord(dataset?.["params"],);
	const connection = params?.["connection"] ?? params?.["uploadConnection"]
		?? dataset?.["connection"];
	return {
		type: text(dataset?.["type"], 128,),
		managed: typeof dataset?.["managed"] === "boolean" ? dataset["managed"] : undefined,
		connection: typeof connection === "string" && connection.length <= 256 && connection.trim() !== ""
			? connection
			: undefined,
	};
}

async function storageEvidence(
	client: DataikuClient,
	root: string,
	names: Set<string>,
	inventory: Row[] | undefined,
	inventoryFailure: ProjectDoctorUnverified | undefined,
	environment: EnvironmentReport | undefined,
) {
	// Prioritize affected datasets, then explicitly managed datasets from the same inventory as doctor.
	const selected = new Map<string, Row | undefined>();
	for (const name of names) {
		if (selected.size >= LIMITS.datasets) break;
		selected.set(name, undefined,);
	}
	for (const row of inventory ?? []) {
		const name = row["name"];
		if (!isCommandSafeId(name,)) continue;
		if (row["managed"] === true && !names.has(name,)) {
			names.add(name,);
			if (selected.size < LIMITS.datasets) selected.set(name, row,);
		} else if (selected.has(name,)) selected.set(name, row,);
	}
	const datasets = await Promise.all(
		Array.from(selected, async ([name, row,],) => {
			let evidence = datasetConnection(row,);
			let status: "available" | EvidenceGapReason = "available";
			if (!evidence.connection || evidence.managed === undefined || !evidence.type) {
				try {
					const detail = datasetConnection(
						asRecord(await client.get(`${root}/datasets/${encodeURIComponent(name,)}`, READ_OPTIONS,),),
					);
					evidence = {
						type: detail.type ?? evidence.type,
						managed: detail.managed ?? evidence.managed,
						connection: detail.connection ?? evidence.connection,
					};
					if (!evidence.connection || evidence.managed === undefined || !evidence.type) {
						status = "not_reported";
					}
				} catch (error) {
					status = evidenceGapReason(error,);
				}
			}
			const connection = environment?.connections.data?.items.find((item,) =>
				item.name === evidence.connection,
			);
			return {
				name,
				status,
				...evidence,
				...(connection
					? {
						connectionEvidence: {
							type: connection.type,
							listedForCaller: connection.listedForCaller,
							allowManagedDatasets: connection.allowManagedDatasets,
							allowWrite: connection.allowWrite,
						},
					}
					: {}),
			};
		},),
	);
	const omitted = Math.max(0, names.size - LIMITS.datasets,);
	const inventoryAccess = inventoryFailure?.reason === "forbidden"
		? "denied"
		: inventory
		? "available"
		: "unknown";
	const status = datasets.length === 0
		? inventoryAccess === "denied" ? "denied" : "unknown"
		: omitted > 0 || !inventory || datasets.some((dataset,) => dataset.status !== "available",)
		? "partial"
		: "available";
	return { status, inventoryAccess, datasets, omitted, };
}

async function reviewFailure(
	client: DataikuClient,
	projectKey: string,
	root: string,
	issue: ProjectDoctorIssue,
	affectedDatasets: Set<string>,
	secrets: readonly string[],
) {
	const scenarioId = issue.object.id;
	const runId = isCommandSafeId(issue.evidence["runId"],) ? issue.evidence["runId"] : undefined;
	const identity = {
		scenarioId,
		runId,
		outcome: "FAILED" as const,
		start: issue.evidence["start"],
		end: issue.evidence["end"],
	};
	const incomplete = (fact: "runId" | "run", reason: EvidenceGapReason,) => ({
		...identity,
		status: "incomplete" as const,
		gaps: [{ fact, reason, },],
		next: issue.next,
	});
	if (!runId) return incomplete("runId", "not_reported",);
	let details: unknown;
	try {
		details = await client.get(
			`${root}/scenarios/${encodeURIComponent(scenarioId,)}/${encodeURIComponent(runId,)}/`,
			READ_OPTIONS,
		);
	} catch (error) {
		return incomplete("run", evidenceGapReason(error,),);
	}
	const { diagnosis, gaps, } = await locateRunFailure(
		client,
		details,
		{ projectKey, scenarioId, runId, secrets, },
		{
			payloadChars: LIMITS.payloadCharsPerFailure,
			schemaColumns: LIMITS.schemaColumnsPerInput,
			columnTextChars: LIMITS.textChars,
		},
	);
	if (!diagnosis.failure) return incomplete("run", "not_reported",);
	const failure = diagnosis.failure;
	const dataset = text(failure["dataset"], 256,);
	if (isCommandSafeId(failure["dataset"],) && failure["datasetProjectKey"] === undefined) {
		affectedDatasets.add(failure["dataset"],);
	}
	const rawInputs = Array.isArray(failure["inputs"],) ? failure["inputs"] : [];
	const inputs = rawInputs.slice(0, LIMITS.inputsPerFailure,).flatMap((value,) =>
		text(value, 256,) ?? [],
	);
	for (const name of inputs) {
		// Foreign inputs aren't sampled as though they belonged to this project.
		if (isCommandSafeId(name,) && !name.includes(".",)) affectedDatasets.add(name,);
	}
	const message = text(failure["message"],);
	const recipe = text(failure["recipe"], 256,);
	const child = failure.childRun;
	const childFailure = child?.failure;
	const atNotebook = failure.notebook !== undefined || childFailure?.notebook !== undefined;
	const factGaps: { fact: string; name?: string; reason: EvidenceGapReason; }[] = gaps.map((
		gap,
	) => ({
		...gap,
		name: text(gap.name, 256,),
	}),);
	if (!hasUsefulScenarioFailureMessage(message,)) {
		factGaps.push({ fact: "message", reason: "not_reported", },);
	}
	if (!recipe && !atNotebook && gaps.length === 0) {
		factGaps.push({ fact: "recipe", reason: "not_reported", },);
	}
	if (rawInputs.length > inputs.length) factGaps.push({ fact: "inputSchema", reason: "limit", },);
	return {
		...identity,
		status: factGaps.length === 0 ? "located" as const : "incomplete" as const,
		failure: {
			stepId: text(failure["stepId"], 256,),
			jobId: text(failure["jobId"], 256,),
			notebook: failure.notebook,
			notebookProjectKey: failure.notebookProjectKey,
			childRun: child && {
				scenarioId: child.scenarioId,
				projectKey: child.projectKey,
				runId: child.runId,
				failure: childFailure && {
					stepId: text(childFailure["stepId"], 256,),
					jobId: text(childFailure["jobId"], 256,),
					notebook: childFailure.notebook,
					notebookProjectKey: childFailure.notebookProjectKey,
					childRun: childFailure.childRun && {
						scenarioId: childFailure.childRun.scenarioId,
						projectKey: childFailure.childRun.projectKey,
						runId: childFailure.childRun.runId,
					},
					message: text(childFailure["message"],),
					errorType: text(childFailure["errorType"], 128,),
				},
			},
			dataset,
			datasetProjectKey: text(failure["datasetProjectKey"], 256,),
			recipe,
			inputs: Array.isArray(failure["inputs"],) ? inputs : undefined,
			message,
			errorType: text(failure["errorType"], 128,),
			...columnError(message, failure["payload"],),
			payload: failure["payload"],
			inputSchemas: failure["inputSchemas"],
		},
		...(factGaps.length > 0 ? { gaps: factGaps, } : {}),
		...(factGaps.length > 0 || atNotebook ? { next: diagnosis.next, } : {}),
		hint: diagnosis.hint,
	};
}

/** Project health plus a strictly bounded, GET-only review of the most recent failed scenarios. */
export async function diagnoseProject(
	client: DataikuClient,
	key: string | undefined,
	secrets: readonly string[],
) {
	const projectKey = requirePathSegment(client.resolveProjectKey(key,), "projectKey",);
	const root = `/public/api/projects/${encodeURIComponent(projectKey,)}`;
	let inventory: Row[] | undefined;
	let inventoryFailure: ProjectDoctorUnverified | undefined;
	const doctor = await runProjectDoctor(client, projectKey, (read,) => {
		inventory = read.value;
		inventoryFailure = read.failure;
	},)
		.catch((error: unknown,) => {
			if (!(error instanceof DataikuError)) throw error;
			throw new DataikuError(error.status, "", "Project metadata could not be read.",);
		},);
	const failed = doctor.checks.flatMap((check,) =>
		check.issues.filter((issue,) => issue.code === "scenario_last_run_failed",),
	).sort((a, b,) =>
		Number(b.evidence["end"] ?? b.evidence["start"] ?? 0,)
		- Number(a.evidence["end"] ?? a.evidence["start"] ?? 0,),
	);
	const environmentRead = client.environment.report(projectKey,).catch((error: unknown,) => {
		if (!(error instanceof DataikuError)) throw error;
		return undefined;
	},);
	const affectedDatasets = new Set<string>();
	const [environment, failures,] = await Promise.all([
		environmentRead,
		(async () => {
			const reviewedFailures = [];
			for (const issue of failed.slice(0, LIMITS.failures,)) {
				reviewedFailures.push(
					await reviewFailure(client, projectKey, root, issue, affectedDatasets, secrets,),
				);
			}
			return reviewedFailures;
		})(),
	],);
	const storage = await storageEvidence(
		client,
		root,
		affectedDatasets,
		inventory,
		inventoryFailure,
		environment,
	);
	const environmentEvidence = projectEnvironmentEvidence(environment,);
	const checks = doctor.checks.map((check,) => ({
		id: check.id,
		status: check.status,
		complete: check.complete,
		issueCount: check.issues.length + (check.omittedIssues ?? 0),
		unverified: check.unverified.slice(0, LIMITS.unverifiedPerCheck,).map((
			{ reason, httpStatus, },
		) => ({ reason, httpStatus, }),),
		omittedUnverified: Math.max(0, check.unverified.length - LIMITS.unverifiedPerCheck,)
			+ (check.omittedUnverified ?? 0),
	}),);
	const omittedFailures = Math.max(0, failed.length - LIMITS.failures,);
	const optionalNext: string[][] = [];
	const pk = `--project-key=${projectKey}`;
	if (
		omittedFailures > 0
		|| checks.some((check,) => !check.complete || check.issueCount > 0 && check.id !== "scenarios",)
	) {
		optionalNext.push(["dss", "project", "doctor", pk,],);
	}
	if (storage.omitted > 0 || storage.inventoryAccess === "unknown") {
		optionalNext.push(["dss", "dataset", "list", pk,],);
	}
	const unreportedStorage = storage.datasets.find((dataset,) => dataset.status === "not_reported",);
	if (unreportedStorage) {
		optionalNext.push(["dss", "dataset", "info", unreportedStorage.name, pk,],);
	}
	if (
		[environmentEvidence.version, environmentEvidence.compute, environmentEvidence.license,].some((
			section,
		) => section.status !== "available" && section.status !== "permission_denied",)
	) optionalNext.push(["dss", "environment", "report", pk,],);
	const readyForReview = failures.length > 0 && failures.every(issue => issue.status === "located",)
		&& optionalNext.length === 0 && storage.status === "available"
		&& !!environmentEvidence.version.dssVersion;
	return reviewedDiagnosis({
		projectKey,
		readOnly: true as const,
		status: doctor.status,
		...(readyForReview
			? {
				hint:
					"For a read-only review, compare each failure's message with its recipe payload and inputSchemas or inspect the named notebook. Report storage, environment and access limits. No repeat reads or logs needed unless a requested fact is missing.",
			}
			: {}),
		summary: {
			...doctor.summary,
			failedScenarios: failed.length,
			diagnosedFailures: failures.length,
			omittedFailures,
		},
		checks,
		failures,
		storage,
		environment: environmentEvidence,
		limits: LIMITS,
		...(optionalNext.length > 0 ? { optionalNext, } : {}),
	}, secrets,);
}
