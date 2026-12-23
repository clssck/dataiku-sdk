import type { ScenarioTriggerFire } from "../../resources/scenarios.js";

/** A trigger fire is not a run. Only offer get-run/log once DSS assigned a run ID. */
export function scenarioTrackingReads(
	scenarioId: string,
	state: Pick<ScenarioTriggerFire, "triggerId" | "triggerRunId"> & {
		runId?: string;
		cancelled?: boolean;
	},
	projectKey?: string,
): string[][] {
	const pk = projectKey === undefined ? [] : ["--project-key", projectKey];
	if (state.cancelled) return [["dss", "scenario", "status", scenarioId, ...pk]];
	if (state.runId) {
		return [
			["dss", "scenario", "get-run", scenarioId, state.runId, ...pk],
			["dss", "scenario", "log", scenarioId, state.runId, ...pk],
		];
	}
	return [
		[
			"dss",
			"scenario",
			"get-run-for-trigger",
			scenarioId,
			state.triggerRunId,
			...(state.triggerId === "manual" ? [] : ["--trigger-id", state.triggerId]),
			...pk,
		],
	];
}
