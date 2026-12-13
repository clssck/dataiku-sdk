import { describe, expect, it, } from "bun:test";
import { cliEnv, dss, dssFailure, sendJson, withCliServer, } from "./_harness.js";

const API = "/public/api";
const KEY = "REVIEW";
const ROOT = `${API}/projects/${KEY}`;
const SECRET = "private-dss-body-sentinel";
const CALLER_KEY = "loopback-only-review-key";
const CODE_SECRET = "private-code-secret-sentinel";
const CODE =
	`df = orders.get_dataframe()\napi_key = "${CODE_SECRET}"\nout = df.groupby("country")["amount_euro"].sum()\n`;
const RUN_ID = "2026-01-03-03-04-00-000";
const FAILED = { outcome: "FAILED", };
const COLUMNS = [
	{ name: "country", type: "string", comment: SECRET, },
	{ name: "amount", type: "double", },
];

interface Reply {
	value: unknown;
	status?: number;
}
const json = (value: unknown, status?: number,): Reply => ({ value, status, });

function fixture(): Record<string, Reply> {
	const reply: Record<string, Reply> = {
		[`${ROOT}/`]: json({ projectKey: KEY, projectAppType: null, },),
		[`${ROOT}/settings`]: json({
			settings: { container: { containerMode: "EXPLICIT", containerConf: "k8s", token: SECRET, }, },
		},),
		[`${ROOT}/scenarios/`]: json([],),
		[`${ROOT}/datasets/`]: json([],),
		[`${API}/auth/info`]: json({
			userProfile: "FULL_DESIGNER",
			authIdentifier: SECRET,
			apiKey: SECRET,
		},),
		[`${API}/projects/`]: json([],),
		[`${API}/connections/get-names/?type=all`]: json(["review-s3",],),
		[`${API}/admin/connections`]: json({
			"review-s3": {
				type: "S3",
				allowWrite: true,
				allowManagedDatasets: true,
				params: { password: SECRET, },
			},
		},),
		[`${API}/admin/code-envs/`]: json([{ envName: "py311", envLang: "PYTHON", },],),
		[`${API}/admin/general-settings`]: json({
			containerSettings: {
				enabled: true,
				executionConfigs: [{ name: "k8s", type: "KUBERNETES", token: SECRET, },],
			},
			sparkSettings: { enabled: false, },
		},),
		[`${API}/admin/licensing/status`]: json({ message: SECRET, }, 403,),
	};
	for (
		const resource of [
			"recipes",
			"managedfolders",
			"savedmodels",
			"evaluationstores",
			"streamingendpoints",
		]
	) {
		reply[`${ROOT}/${resource}/`] = json([],);
	}
	return reply;
}

function failedRun(
	routes: Record<string, Reply>,
	scenario: string,
	end: number,
	payload = CODE,
	inputs = ["orders_joined",],
	message = "KeyError: 'amount_euro'",
): string {
	const recipe = `python_${scenario}`;
	const job = `job_${scenario}`;
	const runPath = `${ROOT}/scenarios/${scenario}/${RUN_ID}/`;
	routes[`${ROOT}/scenarios/${scenario}/`] = json({ id: scenario, params: { steps: [], }, },);
	routes[`${ROOT}/scenarios/${scenario}/get-last-runs/?limit=5`] = json([
		{ runId: "retry", end: 0, },
		{ runId: RUN_ID, end, result: FAILED, },
	],);
	routes[runPath] = json({
		scenarioRun: { runId: RUN_ID, result: FAILED, runAsUser: { apiKey: SECRET, }, },
		stepRuns: [{
			step: { id: "build", },
			result: FAILED,
			additionalReportItems: [
				{ type: "JOB_EXECUTED", jobId: job, outcome: "FAILED", thrown: { message, }, logTail: SECRET, },
				{
					type: "BUILT_DATASET",
					target: { datasetName: "report", projectKey: KEY, },
					outcome: "FAILED",
				},
			],
		},],
	},);
	routes[`${ROOT}/jobs/${job}/`] = json({
		baseStatus: {
			activities: {
				"activity_NP": {
					state: "FAILED",
					recipeName: recipe,
					sources: inputs.map((name,) => ({ id: `${KEY}.${name}`, type: "DATASET", }),),
				},
			},
		},
	},);
	routes[`${ROOT}/recipes/${recipe}?includePayload=true`] = json({
		recipe: { name: recipe, type: "python", },
		payload,
	},);
	return runPath;
}

function withFixture(
	routes: Record<string, Reply>,
	run: (url: string, requests: string[],) => Promise<void>,
): Promise<void> {
	const requests: string[] = [];
	return withCliServer((req, res,) => {
		const path = req.url ?? "";
		requests.push(`${req.method} ${path}`,);
		res.setHeader("DSS-Version", "15.3.2",);
		res.setHeader("DSS-API-Version", "15",);
		const reply = req.method === "GET" ? routes[path] : undefined;
		sendJson(res, reply ? reply.value : { message: SECRET, }, reply?.status ?? (reply ? 200 : 404),);
	}, (url,) => run(url, requests,),);
}

const options = (url: string,) => ({ env: { ...cliEnv(url,), DATAIKU_API_KEY: CALLER_KEY, }, });
const args = ["project", "diagnose", "--project-key", KEY,];

function expectNoSecrets(text: string,): void {
	for (const secret of [SECRET, CALLER_KEY, CODE_SECRET, "storage-password-sentinel",]) {
		expect(text,).not.toContain(secret,);
	}
}

describe("project diagnose", () => {
	it("reviews a located failure, selected-project environment and managed storage with only GETs", async () => {
		const routes = fixture();
		routes[`${ROOT}/scenarios/`] = json([{ id: "nightly", },],);
		const runPath = failedRun(routes, "nightly", 123, `${CODE}print("${CALLER_KEY}")\n`,);
		routes[`${ROOT}/datasets/`] = json([
			{
				name: "orders_joined",
				managed: true,
				type: "S3",
				params: { connection: "review-s3", password: "storage-password-sentinel", },
			},
			{ name: "report", managed: true, type: "S3", },
		],);
		routes[`${ROOT}/datasets/report`] = json({
			managed: true,
			type: "S3",
			params: { connection: "review-s3", },
		},);
		routes[`${ROOT}/datasets/orders_joined/schema`] = json({ columns: COLUMNS, },);
		await withFixture(routes, async (url, requests,) => {
			const doctor = await dss(["project", "doctor", "--project-key", KEY,], options(url,),);
			const scenarios = JSON.parse(doctor.stdout,).checks.find((check: { id: string; },) =>
				check.id === "scenarios",
			);
			expect(scenarios.issues[0].next,).toEqual([[
				"dss",
				"scenario",
				"get-run",
				"nightly",
				RUN_ID,
				`--project-key=${KEY}`,
			],],);
			expect(requests.every((request,) => request.startsWith(`GET ${ROOT}/`,),),).toBe(true,);
			expect(requests,).not.toContain(`GET ${runPath}`,);
			expect(requests,).not.toContain(`GET ${ROOT}/datasets/report`,);
			requests.length = 0;
			const { stdout, stderr, } = await dss(args, options(url,),);
			const report = JSON.parse(stdout,);
			expect(report,).toMatchObject({
				projectKey: KEY,
				readOnly: true,
				status: "issues",
				summary: { failedScenarios: 1, diagnosedFailures: 1, omittedFailures: 0, },
				failures: [{
					scenarioId: "nightly",
					runId: RUN_ID,
					status: "located",
					failure: {
						jobId: "job_nightly",
						dataset: "report",
						recipe: "python_nightly",
						inputs: ["orders_joined",],
						message: "KeyError: 'amount_euro'",
						errorType: "KeyError",
						column: "amount_euro",
						inputSchemas: {
							orders_joined: [{ name: "country", type: "string", }, { name: "amount", type: "double", },],
						},
					},
				},],
				storage: {
					status: "available",
					datasets: [
						{ name: "report", managed: true, type: "S3", connection: "review-s3", },
						{
							name: "orders_joined",
							connectionEvidence: { type: "S3", listedForCaller: true, allowManagedDatasets: true, },
						},
					],
				},
				environment: {
					version: { dssVersion: "15.3.2", dssApiVersion: "15", },
					compute: {
						access: "granted",
						container: { enabled: true, configNames: ["k8s",], },
						projectDefault: { containerConf: "k8s", },
					},
					license: { status: "permission_denied", access: "denied", },
					capabilities: {
						userProfile: "FULL_DESIGNER",
						readAccess: { readProjectSettings: "granted", readLicenseStatus: "denied", },
					},
				},
			},);
			expect(report.failures[0].failure.payload,).toContain(
				'out = df.groupby("country")["amount_euro"]',
			);
			expect(report.failures[0].hint,).toContain("dss recipe set-payload python_nightly",);
			expect(report.failures[0],).not.toHaveProperty("next",);
			expect(report.hint,).toContain("No repeat reads or logs needed",);
			expect(report,).not.toHaveProperty("optionalNext",);
			expectNoSecrets(stdout + stderr,);
			expect(requests.filter((request,) => request === `GET ${ROOT}/datasets/`,),).toHaveLength(1,);
			expect(requests,).toContain(`GET ${ROOT}/settings`,);
			expect(requests,).toContain(`GET ${runPath}`,);
			expect(
				requests.every((request,) =>
					request.startsWith("GET ",) && !/\/log\b|\/projects\/TEST\//.test(request,),
				),
			).toBe(true,);
		},);
	});

	it("uses outer batch credentials for both project and admin evidence", async () => {
		const routes = fixture();
		routes[`${ROOT}/scenarios/`] = json([{ id: "nightly", },],);
		failedRun(routes, "nightly", 123, CODE, [], `ValueError: refused ${CALLER_KEY}`,);
		routes[`${API}/admin/variables/`] = json({ note: `review ${CALLER_KEY}`, },);
		await withFixture(routes, async (url,) => {
			const { stdout, stderr, } = await dss([
				"batch",
				"--url",
				url,
				"--api-key",
				CALLER_KEY,
				"--data",
				JSON.stringify([args, ["admin", "get-variables",],],),
			], { env: cliEnv(url,), },);
			const [project, variables,] = JSON.parse(stdout,).steps;
			expect(project.result.failures[0].failure.message,).toBe("ValueError: refused [redacted]",);
			expect(variables.result.note,).toBe("review [redacted]",);
			expectNoSecrets(stdout + stderr,);
		},);
	});

	it("locates the nested notebook cause and classifies an unreadable child without dumping DSS report text", async () => {
		const routes = fixture();
		const parent = "parent";
		const child = "child";
		const childRun = "2026-01-03-03-04-00-999";
		const childPath = `${ROOT}/scenarios/${child}/${childRun}/`;
		routes[`${ROOT}/scenarios/`] = json([{ id: parent, },],);
		const parentPath = failedRun(routes, parent, 123,);
		routes[parentPath] = json({
			scenarioRun: { runId: RUN_ID, result: FAILED, },
			stepRuns: [{
				step: { id: "launch", type: "run_scenario", },
				result: FAILED,
				additionalReportItems: [{
					type: "SCENARIO_DONE",
					target: { type: "SCENARIO", projectKey: KEY, scenarioId: child, },
					outcome: "FAILED",
					logTail: {
						lines: [
							`2026-01-03 03:04:00,999 INFO [Child] Executing: /usr/bin/python /${SECRET}/scenarios/${KEY}/${child}/${childRun}/runner/script.py`,
						],
					},
				},],
			},],
		},);
		routes[childPath] = json({
			scenarioRun: { runId: childRun, scenario: { id: child, projectKey: KEY, }, result: FAILED, },
			stepRuns: [{
				step: { id: "export", type: "create_jupyter_export", },
				result: FAILED,
				additionalReportItems: [{
					type: "CREATED_JUPYTER_EXPORT",
					outcome: "FAILED",
					target: { type: "JUPYTER_NOTEBOOK", projectKey: KEY, notebookId: "TrialChecks", },
					thrown: {
						message: `${`notebook source: ${CODE_SECRET}\n`.repeat(200,)}\n`
							+ "OperationalError: no such column: no_such_n",
						stack: SECRET,
					},
				},],
			},],
		},);
		await withFixture(routes, async (url, requests,) => {
			const { stdout, stderr, } = await dss(args, options(url,),);
			expect(JSON.parse(stdout,).failures[0],).toMatchObject({
				scenarioId: parent,
				status: "located",
				failure: {
					message: "OperationalError: no such column: no_such_n",
					errorType: "OperationalError",
					column: "no_such_n",
					childRun: {
						scenarioId: child,
						runId: childRun,
						failure: { stepId: "export", notebook: "TrialChecks", },
					},
				},
				next: [["dss", "notebook", "get-jupyter", "TrialChecks", "--project-key", KEY,],],
			},);
			expectNoSecrets(stdout + stderr,);
			expect(requests.filter((request,) => request.includes(`/scenarios/${child}/`,),),).toEqual([
				`GET ${childPath}`,
			],);
			expect(requests.every((request,) => request.startsWith("GET ",) && !request.includes("/log",),),)
				.toBe(true,);
			requests.length = 0;
			routes[childPath] = json({ message: SECRET, }, 403,);
			const denied = await dss(args, options(url,),);
			expect(JSON.parse(denied.stdout,).failures[0],).toMatchObject({
				status: "incomplete",
				gaps: [
					{ fact: "childRun", name: child, reason: "denied", },
					{ fact: "message", reason: "not_reported", },
				],
				next: [
					["dss", "scenario", "get-run", child, childRun, "--project-key", KEY,],
					["dss", "scenario", "log", parent, RUN_ID, "--step-id", "launch", "--project-key", KEY,],
				],
			},);
			expectNoSecrets(denied.stdout + denied.stderr,);
			expect(requests.filter((request,) => request === `GET ${childPath}`,),).toHaveLength(1,);
		},);
	});

	it("identifies a column in a DSS-wrapped Python failure and leaves missing evidence open", async () => {
		const routes = fixture();
		routes[`${ROOT}/scenarios/`] = json([{ id: "refresh", },],);
		failedRun(
			routes,
			"refresh",
			1,
			CODE,
			["orders_joined",],
			"Error in Python process: At line 5: <class 'KeyError'>: Column not found: amount_euro",
		);
		routes[`${ROOT}/datasets/orders_joined/schema`] = json({}, 403,);
		await withFixture(routes, async url => {
			const report = JSON.parse((await dss(args, options(url,),)).stdout,);
			expect(report.failures[0],).toMatchObject({
				status: "incomplete",
				failure: { column: "amount_euro", },
				gaps: [{ fact: "inputSchema", reason: "denied", name: "orders_joined", },],
			},);
			expect(report.hint,).toBeUndefined();
		},);
	});

	it("limits failure reads, payloads, schemas and datasets while preserving required recovery", async () => {
		const routes = fixture();
		const scenarios = Array.from({ length: 5, }, (_, index,) => `scenario_${index}`,);
		routes[`${ROOT}/scenarios/`] = json(scenarios.map((id,) => ({ id, }),),);
		const runPaths = scenarios.map((scenario, index,) => failedRun(routes, scenario, index,),);
		const inputs = ["wide", "restricted", "tokenized_orders", "beyond",];
		failedRun(routes, scenarios[4], 4, `OVERSIZE_CODE_SENTINEL${"x".repeat(6_000,)}`, inputs,);
		routes[runPaths[3]] = json({ message: SECRET, }, 403,);
		failedRun(
			routes,
			scenarios[2],
			2,
			JSON.stringify({
				label: "keep me",
				db: { password: SECRET, url: "postgresql://test:storage-password-sentinel@host/main", },
				apiKey: CALLER_KEY,
			},),
			[],
			"KeyError: 'missing_key'",
		);
		routes[`${ROOT}/datasets/wide/schema`] = json({
			columns: Array.from({ length: 51, }, (_, index,) => ({ name: `c${index}`, type: "string", }),),
		},);
		routes[`${ROOT}/datasets/restricted/schema`] = json({ message: SECRET, }, 403,);
		routes[`${ROOT}/datasets/tokenized_orders/schema`] = json({ columns: COLUMNS, },);
		routes[`${ROOT}/datasets/`] = json(
			Array.from({ length: 10, }, (_, index,) => ({
				name: `managed_${index}`,
				type: "S3",
				managed: true,
			}),),
		);
		routes[`${API}/admin/general-settings`] = json({ unknown: SECRET, },);
		await withFixture(routes, async (url, requests,) => {
			const { stdout, stderr, } = await dss(args, options(url,),);
			const report = JSON.parse(stdout,);
			expect(report,).toMatchObject({
				summary: { failedScenarios: 5, diagnosedFailures: 3, omittedFailures: 2, },
				failures: [
					{
						scenarioId: scenarios[4],
						status: "incomplete",
						gaps: [
							{ fact: "payload", reason: "limit", },
							{ fact: "inputSchema", name: "wide", reason: "limit", },
							{ fact: "inputSchema", name: "restricted", reason: "denied", },
							{ fact: "inputSchema", reason: "limit", },
						],
					},
					{
						scenarioId: scenarios[3],
						status: "incomplete",
						gaps: [{ fact: "run", reason: "denied", },],
					},
					{ scenarioId: scenarios[2], failure: { errorType: "KeyError", errorKey: "missing_key", }, },
				],
				storage: { status: "partial", omitted: 8, },
				environment: {
					compute: { status: "unknown", access: "granted", },
					license: { access: "denied", },
				},
			},);
			expect(report.hint,).toBeUndefined();
			expect(report.storage.datasets,).toHaveLength(6,);
			expect(report.failures[0].failure,).not.toHaveProperty("payload",);
			expect(report.failures[0].failure.inputSchemas,).not.toHaveProperty("wide",);
			expect(report.failures[0].failure.inputSchemas.tokenized_orders,).toHaveLength(2,);
			expect(report.failures[0].next.map((argv: string[],) => argv.slice(1, 4,),),).toContainEqual([
				"recipe",
				"cat",
				`python_${scenarios[4]}`,
			],);
			expect(report.failures[2].failure,).not.toHaveProperty("column",);
			expect(report.failures[2].failure.payload,).toEqual({
				label: "keep me",
				db: { password: "[redacted]", url: "postgresql://[redacted]@host/main", },
				apiKey: "[redacted]",
			},);
			expect(requests,).not.toContain(`GET ${runPaths[0]}`,);
			expect(requests,).not.toContain(`GET ${runPaths[1]}`,);
			expect(requests,).not.toContain(`GET ${ROOT}/datasets/beyond/schema`,);
			expect(requests.filter((request,) => /^GET .*\/datasets\/[^/?]+$/.test(request,),),)
				.toHaveLength(6,);
			expect(stdout,).not.toContain("OVERSIZE_CODE_SENTINEL",);
			expectNoSecrets(stdout + stderr,);
		},);
	});

	it("uses the default project and reports a stored connection without claiming administrative access", async () => {
		const routes = fixture();
		routes[`${ROOT}/datasets/`] = json([{
			name: "orders",
			type: "S3",
			managed: true,
			connection: "review-s3",
		},],);
		routes[`${API}/admin/connections`] = json({ message: SECRET, }, 403,);
		routes[`${API}/admin/licensing/status`] = json({
			features: { spark: false, kubernetes: true, bundle: SECRET, },
		},);
		await withFixture(routes, async (url, requests,) => {
			const env = { ...options(url,).env, DATAIKU_PROJECT_KEY: KEY, };
			const { stdout, stderr, } = await dss(["project", "diagnose",], { env, },);
			const report = JSON.parse(stdout,);
			expect(report.hint,).toBeUndefined();
			expect(report,).toMatchObject({
				projectKey: KEY,
				status: "ok",
				failures: [],
				storage: {
					status: "available",
					datasets: [{
						name: "orders",
						connection: "review-s3",
						connectionEvidence: { listedForCaller: true, },
					},],
				},
				environment: {
					license: { access: "granted", features: { spark: false, kubernetes: true, }, },
					capabilities: {
						readAccess: { readAdminConnections: "denied", listConnectionNames: "granted", },
					},
				},
			},);
			expect(report.storage.datasets[0].connectionEvidence,).not.toHaveProperty(
				"allowManagedDatasets",
			);
			expect(requests,).not.toContain(`GET ${ROOT}/datasets/orders`,);
			expectNoSecrets(stdout + stderr,);
		},);
	});

	it("does not dump the server body when the selected project is denied", async () => {
		await withFixture({ [`${ROOT}/`]: json({ message: SECRET, }, 403,), }, async (url, requests,) => {
			const failure = await dssFailure(args, options(url,),);
			expect(failure.code,).toBe(2,);
			expectNoSecrets(failure.stdout + failure.stderr,);
			expect(requests,).toEqual([`GET ${ROOT}/`,],);
		},);
	});
});
