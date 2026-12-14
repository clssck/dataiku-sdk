import { commandActionSummary, } from "../src/cli/contract.js";
import type { CaseResult, } from "./live-context.js";

/** Explicit reviewed inventory. New actions must be classified, not silently absorbed by a resource wildcard. */
export const LIVE_COVERAGE_CATALOGUE: Record<
	string,
	{ profile: string; reason: string; actions: readonly string[]; }
> = {
	"admin": {
		profile: "infrastructure",
		reason:
			"Instance administration requires separate authorization; project tests must not alter shared settings, licenses, or variables.",
		actions: [
			"get-general-settings",
			"save-general-settings",
			"list-logs",
			"get-log",
			"add-audit-event",
			"get-variables",
			"save-variables",
			"get-license-status",
			"set-license",
			"get-internal-metrics",
			"get-prometheus-metrics",
			"get-llm-cost-counters",
		],
	},
	"global-tag": {
		profile: "infrastructure",
		reason: "Global tag categories and their assignments are shared across projects.",
		actions: [
			"list",
			"get",
			"create",
			"update",
			"delete",
			"get-tag",
			"create-tag",
			"update-tag",
			"delete-tag",
		],
	},
	"model-comparison": {
		profile: "ml",
		reason: "Requires a project with comparable trained models.",
		actions: ["list", "get", "create", "update", "delete",],
	},
	"evaluation-comparison": {
		profile: "ml",
		reason: "Requires compatible model evaluations in the project.",
		actions: ["list", "get", "create", "update", "delete",],
	},
	"feature-store": {
		profile: "infrastructure",
		reason: "Requires access to the DSS instance feature store.",
		actions: ["list-feature-groups",],
	},
	"project": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"create",
			"delete",
			"diagnose",
			"doctor",
			"duplicate",
			"export",
			"flow",
			"get",
			"import",
			"inspect-archive",
			"list",
			"map",
			"metadata",
			"metadata-set",
			"permissions-get",
			"permissions-set",
			"push-to-git-remote",
			"settings-get",
			"settings-set",
			"tags-get",
			"tags-set",
			"test-report",
			"testing-status",
		],
	},
	"analysis": {
		"profile": "ml",
		"reason":
			"Requires a DSS Visual ML license and training runtime; uncovered actions need an asserted lifecycle scenario.",
		"actions": [
			"create",
			"delete",
			"get",
			"list",
			"list-ml-tasks",
			"update",
		],
	},
	"ml-task": {
		"profile": "ml",
		"reason":
			"Requires a DSS Visual ML license and training runtime; uncovered actions need an asserted lifecycle scenario.",
		"actions": [
			"compute-diagnostics",
			"create",
			"create-for-dataset",
			"delete",
			"deploy",
			"diagnostics",
			"download-documentation",
			"download-scoring-jar",
			"download-scoring-pmml",
			"evaluate",
			"generate-documentation",
			"get-settings",
			"list",
			"list-models",
			"model-details",
			"models-snippets",
			"reguess",
			"reguess-forecasting",
			"set-settings",
			"set-user-meta",
			"settings-summary",
			"status",
			"train",
		],
	},
	"saved-model": {
		"profile": "ml",
		"reason":
			"Requires a DSS Visual ML license and training runtime; uncovered actions need an asserted lifecycle scenario.",
		"actions": [
			"compute-diagnostics",
			"create-external",
			"delete",
			"delete-versions",
			"diagnostics",
			"download-documentation",
			"download-scoring-jar",
			"download-scoring-pmml",
			"evaluate-version",
			"external-metadata-get",
			"external-metadata-put",
			"generate-documentation",
			"get",
			"import-mlflow-version",
			"import-mlflow-version-from-folder",
			"list",
			"list-versions",
			"set-active",
			"set-user-meta",
			"update-settings",
			"version-details",
			"version-snippet",
		],
	},
	"model-evaluation-store": {
		"profile": "ml",
		"reason":
			"Requires a DSS Visual ML license and training runtime; uncovered actions need an asserted lifecycle scenario.",
		"actions": [
			"create",
			"delete",
			"get",
			"list",
			"list-evaluations",
		],
	},
	"app": {
		"profile": "applications",
		"reason":
			"Requires the relevant application/plugin capability; external templates must be explicitly configured and read-only.",
		"actions": [
			"business-app-instance-permissions",
			"compare-manifest",
			"create-instance",
			"create-successor-instance",
			"delete-instance",
			"instance-manifest",
			"instances",
			"list",
			"manifest",
			"manifest-snapshot",
			"manifest-version",
			"permissions-diff",
			"permissions-restore",
			"permissions-snapshot",
			"save-instance-manifest",
			"set-manifest-version",
			"successor-preflight",
			"tile-add",
			"tile-move",
			"tile-remove",
			"tile-update",
			"validate-manifest",
			"verify-instance",
		],
	},
	"business-app": {
		"profile": "applications",
		"reason":
			"Requires the relevant application/plugin capability; external templates must be explicitly configured and read-only.",
		"actions": [
			"create-instance",
			"get",
			"install-from-archive",
			"instances",
			"list",
			"save-settings",
			"settings",
			"upgrade-instance",
		],
	},
	"webapp": {
		"profile": "applications",
		"reason":
			"Requires the relevant application/plugin capability; external templates must be explicitly configured and read-only.",
		"actions": [
			"backend-state",
			"create",
			"get-settings",
			"list",
			"restart-backend",
			"stop-backend",
			"trust",
			"update-settings",
		],
	},
	"api-service": {
		"profile": "applications",
		"reason":
			"Requires the relevant application/plugin capability; external templates must be explicitly configured and read-only.",
		"actions": [
			"add-prediction-endpoint",
			"create",
			"create-package",
			"delete-package",
			"download-package",
			"get-settings",
			"list",
			"list-packages",
			"package-summary",
			"publish-package",
			"save-settings",
		],
	},
	"api-deployer": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"create-deployment",
			"create-infra",
			"create-service",
			"delete-deployment",
			"delete-infra",
			"delete-service",
			"delete-version",
			"deploy",
			"deployment-settings",
			"deployment-status",
			"get-deployment",
			"get-infra",
			"get-service",
			"list-deployments",
			"list-infras",
			"list-services",
			"list-stages",
			"publish-version",
			"save-deployment-settings",
		],
	},
	"bundle": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"activate",
			"create-project",
			"delete-exported",
			"delete-imported",
			"download-exported",
			"export",
			"get-exported",
			"import-from-archive",
			"import-from-stream",
			"list-exported",
			"list-imported",
			"preload",
			"publish",
		],
	},
	"project-deployer": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"create-deployment",
			"create-infra",
			"create-project",
			"delete-bundle",
			"delete-deployment",
			"delete-infra",
			"delete-project",
			"deploy",
			"deployment-settings",
			"deployment-status",
			"get-deployment",
			"get-infra",
			"governance-status",
			"infra-settings",
			"list-deployments",
			"list-infras",
			"list-projects",
			"list-stages",
			"project-settings",
			"project-status",
			"save-deployment-settings",
			"save-infra-settings",
			"save-project-settings",
			"upload-bundle",
			"run-test-scenarios",
			"testing-status",
		],
	},
	"project-folder": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"create-child",
			"delete",
			"get",
			"settings-get",
			"move",
			"move-project",
			"root",
			"settings-set",
		],
	},
	"project-git": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"add-library",
			"branches",
			"commit",
			"create-branch",
			"create-tag",
			"current-branch",
			"delete-branch",
			"delete-tag",
			"diff",
			"drop-and-rebuild",
			"fetch",
			"future-abort",
			"future-status",
			"future-wait",
			"get-remote",
			"list-libraries",
			"log",
			"pull",
			"push",
			"push-all-libraries",
			"push-library",
			"remove-library",
			"remove-remote",
			"reset-all-libraries",
			"reset-library",
			"reset-to-head",
			"reset-to-upstream",
			"revert-commit",
			"revert-to-revision",
			"set-library",
			"set-remote",
			"status",
			"switch",
			"tags",
		],
	},
	"project-library": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"create-file",
			"create-folder",
			"delete",
			"diff",
			"get",
			"get-bytes",
			"list",
			"move",
			"put",
			"rename",
		],
	},
	"streaming-endpoint": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"create",
			"create-managed",
			"delete",
			"get",
			"list",
			"schema",
			"set-schema",
			"update-settings",
		],
	},
	"continuous-activity": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"list",
			"start",
			"status",
			"stop",
		],
	},
	"statistics": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"create-worksheet",
			"delete-worksheet",
			"get-worksheet",
			"list-worksheets",
			"run-card",
			"run-computation",
			"run-worksheet",
			"update-worksheet",
		],
	},
	"discussion": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"create",
			"get",
			"list",
			"reply",
			"update",
		],
	},
	"meaning": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"create",
			"delete",
			"get",
			"list",
			"update",
		],
	},
	"messaging-channel": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"create",
			"delete",
			"get",
			"list",
			"permissions-get",
			"permissions-set",
			"send",
			"settings-get",
			"settings-set",
		],
	},
	"workspace": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"add-object",
			"create",
			"delete",
			"get",
			"list",
			"list-objects",
			"remove-object",
			"update-settings",
		],
	},
	"metrics": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"dataset-compute",
			"dataset-run-checks",
			"dataset-get",
			"dataset-history",
			"folder-get",
		],
	},
	"doctor": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"run",
		],
	},
	"environment": {
		profile: "core",
		reason: "Read-only capability evidence depends on the connected instance and caller permissions.",
		actions: ["report",],
	},
	"wiki": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"attach",
			"create",
			"delete",
			"detach",
			"get",
			"list",
			"settings",
			"update",
			"update-settings",
		],
	},
	"dashboard": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"create",
			"delete",
			"export",
			"get",
			"list",
			"update",
		],
	},
	"insight": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"create",
			"delete",
			"get",
			"list",
			"update",
		],
	},
	"data-collection": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"add-object",
			"create",
			"delete",
			"get",
			"list",
			"list-objects",
			"remove-dataset",
			"settings-set",
		],
	},
	"data-quality": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"assert-results",
			"compute",
			"create-rule",
			"delete-history",
			"delete-rule",
			"get-rule",
			"history",
			"instance-status",
			"last-results",
			"list-rule-types",
			"partitions-status",
			"project-status",
			"project-timeline",
			"rules",
			"status",
			"current-status",
			"status-by-partition",
			"update-rule",
		],
	},
	"future": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"abort",
			"get",
			"list",
			"peek",
			"wait",
		],
	},
	"group": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"create",
			"delete",
			"get",
			"list",
			"update",
		],
	},
	"flow": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"download-documentation",
			"generate-documentation",
			"propagate-schema",
		],
	},
	"mlflow": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"clean-db",
			"create-experiments-dataset",
			"deploy-run",
			"garbage-collect",
			"list-models",
			"set-inference-info",
		],
	},
	"flow-zone": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"create",
			"delete",
			"find",
			"get",
			"graph",
			"list",
			"move",
			"organize",
			"plan",
			"update",
		],
	},
	"dataset": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"assert-count",
			"assert-schema",
			"clear",
			"clone",
			"column-lineage",
			"create",
			"create-managed",
			"delete",
			"download",
			"files",
			"get",
			"import-file",
			"info",
			"list",
			"list-partitions",
			"metadata",
			"metadata-set",
			"preview",
			"refresh-schema",
			"rename",
			"schema",
			"source",
			"sync-hive-metastore",
			"update",
			"update-from-hive",
			"upload-file",
			"validate-build",
		],
	},
	"recipe": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"add-input",
			"assert-unchanged",
			"cat",
			"clone",
			"create",
			"delete",
			"diff",
			"download",
			"download-code",
			"get",
			"get-payload",
			"metadata",
			"metadata-set",
			"list",
			"list-types",
			"remove-input",
			"restore",
			"run",
			"set-payload",
			"update",
			"update-schema",
			"validate-graph",
		],
	},
	"job": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"abort",
			"build",
			"build-and-wait",
			"get",
			"list",
			"log",
			"log-url",
			"monitor",
			"summary",
			"wait",
			"watch",
		],
	},
	"knowledge-bank": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"clear",
			"search",
		],
	},
	"llm": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"completions",
			"embeddings",
			"list",
		],
	},
	"macro": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"abort",
			"get",
			"list",
			"result",
			"run",
			"run-and-wait",
			"state",
		],
	},
	"scenario": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"abort",
			"create",
			"delete",
			"get",
			"payload-get",
			"get-run",
			"last-runs",
			"list",
			"log",
			"run",
			"run-and-wait",
			"active-set",
			"payload-set",
			"status",
			"get-run-for-trigger",
			"reporter-add",
			"reporter-list",
			"reporter-remove",
			"run-as-set",
			"run-report",
			"runs-by-date",
			"trigger-add",
			"trigger-list",
			"trigger-remove",
			"update",
		],
	},
	"folder": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"contents",
			"create",
			"delete",
			"delete-file",
			"download",
			"get",
			"list",
			"update",
			"upload",
		],
	},
	"variable": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"get",
			"set",
		],
	},
	"connection": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"admin-list",
			"create",
			"delete",
			"execute-import",
			"get",
			"infer",
			"info",
			"list",
			"prepare-import",
			"schemas",
			"tables",
			"test",
			"update",
		],
	},
	"code-env": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"create",
			"delete",
			"get",
			"get-definition",
			"get-log",
			"list",
			"list-logs",
			"set-definition",
			"set-jupyter",
			"set-packages",
			"update-images",
			"update-packages",
			"usages",
			"version",
		],
	},
	"sql": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"query",
		],
	},
	"user": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"activity",
			"activity-get",
			"create",
			"delete",
			"external-groups",
			"external-users",
			"get",
			"list",
			"provision",
			"resync",
			"resync-multi",
			"update",
		],
	},
	"code": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"run",
		],
	},
	"notebook": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"clear-jupyter-outputs",
			"clear-sql-history",
			"delete-jupyter",
			"delete-sql",
			"get-jupyter",
			"get-sql",
			"history-sql",
			"list-jupyter",
			"list-sql",
			"save-jupyter",
			"save-sql",
			"sessions-jupyter",
			"unload-jupyter",
		],
	},
	"plugin": {
		"profile": "infrastructure",
		"reason":
			"Requires explicit instance privileges or configured external infrastructure; the core project does not authorize global mutations.",
		"actions": [
			"code-env-create",
			"code-env-update",
			"contents-delete",
			"contents-get",
			"contents-list",
			"contents-put",
			"create-dev",
			"delete",
			"delete-git-remote",
			"details",
			"download",
			"fetch",
			"folder-add",
			"get-git-remote",
			"git-branches",
			"install-from-git",
			"install-from-store",
			"install-from-zip",
			"list",
			"move",
			"move-to-dev",
			"pull",
			"push",
			"rename",
			"reset-local",
			"reset-remote",
			"set-git-remote",
			"settings-get",
			"settings-set",
			"update-from-git",
			"update-from-store",
			"update-from-zip",
			"usages",
		],
	},
	"commands": {
		"profile": "offline",
		"reason":
			"Local configuration/protocol behavior belongs to the hermetic suite; no live execution is claimed.",
		"actions": [
			"run",
		],
	},
	"agent": {
		"profile": "offline",
		"reason":
			"Local configuration/protocol behavior belongs to the hermetic suite; no live execution is claimed.",
		"actions": [
			"contract",
		],
	},
	"version": {
		"profile": "offline",
		"reason":
			"Local configuration/protocol behavior belongs to the hermetic suite; no live execution is claimed.",
		"actions": [
			"run",
		],
	},
	"install-skill": {
		"profile": "offline",
		"reason":
			"Local configuration/protocol behavior belongs to the hermetic suite; no live execution is claimed.",
		"actions": [
			"run",
		],
	},
	"cleanup": {
		"profile": "offline",
		"reason":
			"Local configuration/protocol behavior belongs to the hermetic suite; no live execution is claimed.",
		"actions": [
			"run",
		],
	},
	"fixtures": {
		"profile": "core",
		"reason":
			"Project-scoped behavioral coverage requires a passing scenario; discovery and plans alone do not qualify.",
		"actions": [
			"run",
		],
	},
	"batch": {
		"profile": "offline",
		"reason":
			"Local configuration/protocol behavior belongs to the hermetic suite; no live execution is claimed.",
		"actions": [
			"run",
		],
	},
	"auth": {
		"profile": "offline",
		"reason":
			"Local configuration/protocol behavior belongs to the hermetic suite; no live execution is claimed.",
		"actions": [
			"login",
		],
	},
};
export interface CoverageRow {
	id: string;
	resource: string;
	action: string;
	profile: string;
	status: "passed" | "failed" | "blocked" | "unsupported" | "uncovered";
	reason: string;
	caseIds: string[];
	executed: boolean;
}
export function checkLiveCoverageCatalogue(
	summary: Record<string, string[]> = commandActionSummary(),
): void {
	const actual = new Set(
		Object.entries(summary,).flatMap(([resource, actions,],) =>
			actions.map(action => `${resource}.${action}`,),
		),
	);
	const classified = new Set(
		Object.entries(LIVE_COVERAGE_CATALOGUE,).flatMap(([resource, entry,],) =>
			entry.actions.map(action => `${resource}.${action}`,),
		),
	);
	const added = [...actual,].filter(id => !classified.has(id,),);
	const removed = [...classified,].filter(id => !actual.has(id,),);
	if (added.length || removed.length) {
		throw new Error(
			`Live coverage catalogue drift: unclassified=${added.sort().join(",",)}; obsolete=${
				removed.sort().join(",",)
			}`,
		);
	}
}
export function liveCoverage(cases: CaseResult[], enabledProfiles: string[],): CoverageRow[] {
	const rows: CoverageRow[] = [];
	for (const [resource, entry,] of Object.entries(LIVE_COVERAGE_CATALOGUE,)) {
		for (const action of entry.actions) {
			const id = `${resource}.${action}`;
			const relevant = cases.filter(item => item.actions.includes(id,),);
			const executed = relevant.some(item => item.executedActions.includes(id,),);
			const failed = relevant.find(item => item.status === "failed",);
			const passing = relevant.find(item =>
				item.status === "passed" && item.executedActions.includes(id,),
			);
			const limited = relevant.find(item =>
				item.status === "blocked" || item.status === "unsupported",
			);
			const status = failed ? "failed" : passing ? "passed" : limited ? limited.status : "uncovered";
			const reason = failed?.error
				?? (passing
					? "Successful non-preview CLI invocation inside a passing behavioral case."
					: limited?.error ?? (!enabledProfiles.includes(entry.profile,)
						? `Profile not selected: ${entry.profile}. ${entry.reason}`
						: entry.reason));
			rows.push({
				id,
				resource,
				action,
				profile: entry.profile,
				status,
				reason,
				caseIds: relevant.map(item => item.id,),
				executed,
			},);
		}
	}
	return rows.sort((a, b,) => a.id.localeCompare(b.id,),);
}
