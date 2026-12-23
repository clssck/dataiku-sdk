/**
 * Plain data shared by the compact read shapers (src/cli/result-shapes.ts) and
 * the discovery output schemas (src/cli/output-schemas.ts), so the advertised
 * schema is the emitted shape. Imports nothing: the schema generator loads it
 * without the CLI runtime.
 */

/**
 * Settings-object noise `dataset get` / `project get` drop: metrics and check
 * configuration, version stamps and checklists that agents never edit.
 */
export const DATASET_GET_DROPPED_KEYS = [
	"metrics",
	"metricsChecks",
	"versionTag",
	"creationTag",
	"checklists",
] as const;

export const PROJECT_GET_DROPPED_KEYS = [
	...DATASET_GET_DROPPED_KEYS,
	"objectImgHash",
	"isProjectImg",
	"defaultImgColor",
	"imgPattern",
] as const;

const STRING = { type: "string" };
const NUMBER = { type: "number" };
const BOOLEAN = { type: "boolean" };

/** Discovery output schemas of the `job get` and `dataset info` compact defaults. */
export function compactReadOutputSchemas(): Record<string, Record<string, unknown>> {
	const errorSchema = {
		type: "object",
		additionalProperties: false,
		properties: { type: STRING, message: STRING },
	};
	const triggerSchema = {
		type: "object",
		additionalProperties: false,
		properties: { type: STRING, name: STRING },
	};
	const failureSchema = {
		type: "object",
		additionalProperties: false,
		properties: {
			stepId: STRING,
			jobId: STRING,
			dataset: STRING,
			datasetProjectKey: STRING,
			recipe: STRING,
			inputs: { type: "array", items: { type: "string" } },
			message: STRING,
			errorType: STRING,
			notebook: STRING,
			notebookProjectKey: STRING,
			childRun: {
				type: "object",
				additionalProperties: false,
				required: ["scenarioId"],
				properties: {
					scenarioId: STRING,
					projectKey: STRING,
					runId: STRING,
					failure: { type: "object" },
				},
			},
			payload: {
				description:
					"The failed recipe's payload: code as a string, a visual recipe's JSON as an object. Absent when unreadable or large; `next` then has the command.",
				type: ["string", "object", "array"],
			},
			inputSchemas: {
				type: "object",
				description: "Columns of the failed recipe's inputs, by input name.",
				additionalProperties: {
					type: "array",
					items: {
						type: "object",
						additionalProperties: false,
						required: ["name", "type"],
						properties: { name: STRING, type: STRING },
					},
				},
			},
		},
	};
	const nextSchema = {
		type: "array",
		description: "Next commands to run, each as an argv array.",
		items: { type: "array", items: STRING },
	};
	const optionalNextSchema = {
		...nextSchema,
		description:
			"Optional investigation only; these commands are not needed before acting on the evidence.",
	};
	const accessSchema = { enum: ["granted", "denied", "unknown"] };
	const evidenceSection = (properties: Record<string, unknown>) => ({
		type: "object",
		required: ["status"],
		properties: { status: STRING, ...properties },
	});
	const schemas = {
		"project.diagnose": {
			type: "object",
			additionalProperties: false,
			required: [
				"projectKey",
				"readOnly",
				"status",
				"summary",
				"checks",
				"failures",
				"storage",
				"environment",
				"limits",
			],
			properties: {
				projectKey: STRING,
				readOnly: { const: true },
				status: { enum: ["ok", "issues", "partial", "unavailable"] },
				hint: STRING,
				summary: {
					type: "object",
					properties: {
						failedScenarios: NUMBER,
						diagnosedFailures: NUMBER,
						omittedFailures: NUMBER,
					},
				},
				checks: {
					type: "array",
					items: evidenceSection({
						id: STRING,
						complete: BOOLEAN,
						issueCount: NUMBER,
						unverified: {
							type: "array",
							items: { type: "object", properties: { reason: STRING, httpStatus: NUMBER } },
						},
						omittedUnverified: NUMBER,
					}),
				},
				failures: {
					type: "array",
					items: evidenceSection({
						scenarioId: STRING,
						runId: STRING,
						outcome: { const: "FAILED" },
						start: NUMBER,
						end: NUMBER,
						failure: {
							...failureSchema,
							properties: {
								...failureSchema.properties,
								column: STRING,
								columnEvidence: STRING,
								errorKey: STRING,
							},
						},
						gaps: {
							type: "array",
							items: {
								type: "object",
								required: ["fact", "reason"],
								properties: {
									fact: STRING,
									name: STRING,
									reason: {
										enum: [
											"denied",
											"not_found",
											"limit",
											"not_reported",
											"out_of_scope",
											"unknown",
										],
									},
								},
							},
						},
						next: nextSchema,
						hint: STRING,
					}),
				},
				storage: evidenceSection({
					inventoryAccess: STRING,
					omitted: NUMBER,
					datasets: {
						type: "array",
						items: evidenceSection({
							name: STRING,
							type: STRING,
							managed: BOOLEAN,
							connection: STRING,
							connectionEvidence: { type: "object" },
						}),
					},
				}),
				environment: {
					type: "object",
					properties: {
						version: evidenceSection({
							dssVersion: STRING,
							dssApiVersion: STRING,
							observedVersions: { type: "array" },
						}),
						compute: evidenceSection({
							access: accessSchema,
							container: { type: "object" },
							spark: { type: "object" },
							projectDefault: { type: "object" },
						}),
						license: evidenceSection({
							access: accessSchema,
							flags: { type: "object" },
							base: { type: "object" },
							features: { type: "object" },
							profile: { type: "object" },
						}),
						capabilities: {
							type: "object",
							properties: {
								userProfile: STRING,
								readAccess: { type: "object", additionalProperties: accessSchema },
								codeEnvs: evidenceSection({ reportedCount: NUMBER }),
								projectDefaults: { type: "object" },
								connectionAccess: STRING,
							},
						},
					},
				},
				limits: { type: "object", additionalProperties: NUMBER },
				optionalNext: optionalNextSchema,
			},
		},
		"job.get": {
			type: "object",
			additionalProperties: false,
			required: ["id", "state"],
			properties: {
				id: STRING,
				name: STRING,
				type: STRING,
				state: STRING,
				initiator: STRING,
				triggeredFrom: STRING,
				startTime: NUMBER,
				endTime: NUMBER,
				outputs: {
					type: "array",
					items: {
						type: "object",
						additionalProperties: false,
						properties: { type: STRING, id: STRING, projectKey: STRING, partition: STRING },
					},
				},
				progress: { type: "object", additionalProperties: NUMBER },
				error: errorSchema,
				activities: {
					type: "array",
					items: {
						type: "object",
						additionalProperties: false,
						properties: {
							id: STRING,
							recipe: STRING,
							recipeType: STRING,
							state: STRING,
							totalTime: NUMBER,
							warnings: NUMBER,
							error: errorSchema,
							message: STRING,
						},
					},
				},
			},
		},
		"dataset.info": {
			type: "object",
			additionalProperties: false,
			required: ["name"],
			properties: {
				name: STRING,
				type: STRING,
				managed: BOOLEAN,
				connection: STRING,
				formatType: STRING,
				partitioned: BOOLEAN,
				schema: {
					type: "array",
					items: {
						type: "object",
						additionalProperties: false,
						required: ["name", "type"],
						properties: { name: STRING, type: STRING, meaning: STRING, comment: STRING },
					},
				},
				recipes: { type: "array", items: STRING },
				buildable: BOOLEAN,
				upstreamBuildable: BOOLEAN,
				downstreamBuildable: BOOLEAN,
				tags: { type: "array", items: STRING },
				dataQuality: { type: "object", additionalProperties: true },
				lastBuild: {
					type: "object",
					additionalProperties: false,
					properties: { jobId: STRING, success: BOOLEAN, startTime: NUMBER, endTime: NUMBER },
				},
				lastModifiedOn: NUMBER,
				lastModifiedBy: STRING,
			},
		},
		"scenario.get-run": {
			type: "object",
			additionalProperties: false,
			required: ["runId", "steps"],
			properties: {
				runId: STRING,
				scenarioId: STRING,
				projectKey: STRING,
				outcome: STRING,
				start: NUMBER,
				end: NUMBER,
				durationMs: NUMBER,
				trigger: triggerSchema,
				steps: {
					type: "array",
					items: {
						type: "object",
						additionalProperties: false,
						properties: {
							id: STRING,
							name: STRING,
							type: STRING,
							outcome: STRING,
							message: STRING,
							datasets: {
								type: "array",
								items: {
									type: "object",
									additionalProperties: false,
									properties: {
										dataset: STRING,
										projectKey: STRING,
										partition: STRING,
										outcome: STRING,
									},
								},
							},
							jobs: {
								type: "array",
								items: {
									type: "object",
									additionalProperties: false,
									properties: { jobId: STRING, outcome: STRING, message: STRING },
								},
							},
						},
					},
				},
				failure: failureSchema,
				next: nextSchema,
				optionalNext: optionalNextSchema,
				hint: {
					type: "string",
					description: "Suggested action for the diagnosed failure.",
				},
			},
		},
		"scenario.last-runs": {
			type: "array",
			items: {
				type: "object",
				additionalProperties: false,
				required: ["runId"],
				properties: {
					runId: STRING,
					outcome: STRING,
					start: NUMBER,
					end: NUMBER,
					trigger: triggerSchema,
					failure: { type: "object", additionalProperties: false, properties: { message: STRING } },
					next: nextSchema,
				},
			},
		},
	};
	return { ...schemas, "scenario.runs-by-date": schemas["scenario.last-runs"] };
}
