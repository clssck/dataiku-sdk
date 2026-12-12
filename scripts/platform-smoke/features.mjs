import { parquetWriteBuffer, } from "hyparquet-writer";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as path from "node:path";
import {
	ADMIN_SECRET,
	API_KEY,
	CONNECTION_SECRET,
	DATASETS_PATH,
	DETECT_EXCEL,
	DSS_VERSION,
	ERROR_DETAIL,
	FUTURE_PATH,
	MANIFEST_PATH,
	PROJECT,
	PROJECT_PATH,
	SCENARIO_ID,
	startFakeDss,
	WORKBOOK_COLUMNS,
} from "./fake-dss.mjs";

const FIXTURES = path.resolve(import.meta.dir, "../../tests/fixtures/import-file",);
const PROJECT_ARG = ["--project-key", PROJECT,];
const ADMIN_SETTINGS = "/public/api/admin/general-settings";

async function runCli(cli, cwd, url, args, expectedExit = 0,) {
	// No inherited DSS settings, saved credentials, proxies, or Bun dotenv.
	const env = {
		SystemRoot: process.env.SystemRoot,
		TEMP: cwd,
		TMPDIR: cwd,
		DSS_CONFIG_DIR: path.join(cwd, "empty config",),
		DATAIKU_DISABLE_ENV: "1",
	};
	const child = Bun.spawn([
		process.execPath,
		"--no-env-file",
		cli,
		...args,
		"--url",
		url,
		"--api-key",
		API_KEY,
	], {
		cwd,
		env,
		stdin: "ignore",
		stdout: "pipe",
		stderr: "pipe",
		timeout: 25_000,
	},);
	const [stdout, stderr, exit,] = await Promise.all([
		new Response(child.stdout,).text(),
		new Response(child.stderr,).text(),
		child.exited,
	],);
	const command = args.slice(0, 2,).join(" ",);
	assert.equal(exit, expectedExit, `packaged ${command} failed (${exit}): ${stdout}${stderr}`,);
	try {
		return JSON.parse(stdout,);
	} catch {
		throw new Error(`packaged ${command} did not return JSON: ${stdout}${stderr}`,);
	}
}

const writes = (fake, from,) =>
	fake.requests.slice(from,).filter(({ method, },) => method !== "GET",);
const columnTypes = (columns,) =>
	Object.fromEntries(columns.map(({ name, type, },) => [name, type,],),);

async function checkImports(run, fake, cwd,) {
	const listing = await run(["dataset", "list", ...PROJECT_ARG,],);
	assert(
		listing.some(({ name, },) => name === "orders",),
		"installed dataset list lost the fake DSS dataset",
	);

	const parquet = [
		"dataset",
		"import-file",
		"purchase_parquet",
		path.join(FIXTURES, "purchase_events.parquet",),
		...PROJECT_ARG,
	];
	let mark = fake.requests.length;
	const preview = await run([...parquet, "--dry-run",],);
	assert.equal(preview.dryRun, true,);
	assert.equal(preview.rows, 8,);
	assert.deepEqual(fake.requests.slice(mark,), [{ method: "GET", path: DATASETS_PATH, },],);
	const decoded = await run(parquet,);
	assert.equal(decoded.format, "parquet",);
	assert.equal(decoded.normalized, true,);
	assert.equal(decoded.rows, 8,);
	assert.equal(decoded.schemaSource, "inferred",);
	const types = columnTypes(decoded.columns,);
	assert.equal(types.event_time, "datetimenotz",);
	assert.equal(types.line_items, "array",);
	assert.equal(types.quantity, "bigint",);
	assert.equal(types.amount_usd, "double",);
	assert.equal(types.is_gift, "boolean",);
	const dataset = fake.datasets.get("purchase_parquet",);
	assert.equal(dataset.formatType, "csv",);
	assert.equal(dataset.formatParams.arrayMapFormat, "json",);
	assert.deepEqual(dataset.schema.columns, decoded.columns,);
	const canonical = fake.uploads.get("purchase_parquet",);
	assert.equal(canonical.name, "purchase_parquet.csv",);
	assert.equal(canonical.size, preview.bytes,);
	const [header, first,] = (await canonical.text()).split("\n", 2,);
	assert.equal(header, decoded.columns.map(({ name, },) => name,).join(",",),);
	assert(first.startsWith("E1001,O-2001,purchase,2026-11-02 14:03:11.000,Zoë Ångström,",),);
	assert(
		first.includes('""sku"":""SKU-ALPHA""',),
		"the canonical CSV lost the nested Parquet line item",
	);

	// The DuckDB fixture uses strings. An additional real Parquet file covers the
	// logical ENUM decoder with Unicode, CSV quoting and null in the same column.
	const enumFile = path.join(cwd, "enum values.parquet",);
	await Bun.write(
		enumFile,
		parquetWriteBuffer({
			columnData: [{ name: "label", data: ["ÅÄÖ", '日本語,"✓"', null,], },],
			schema: [
				{ name: "root", num_children: 1, },
				{
					name: "label",
					type: "BYTE_ARRAY",
					logical_type: { type: "ENUM", },
					repetition_type: "OPTIONAL",
				},
			],
		},),
	);
	const enumImport = await run([
		"dataset",
		"import-file",
		"enum_values",
		enumFile,
		"--format",
		"parquet",
		...PROJECT_ARG,
	],);
	assert.deepEqual(enumImport.columns, [{ name: "label", type: "string", },],);
	assert.equal(await fake.uploads.get("enum_values",).text(), 'label\nÅÄÖ\n"日本語,""✓"""\n""\n',);

	const workbook = path.join(FIXTURES, "purchase_events.xlsx",);
	const excel = ["dataset", "import-file", "purchase_excel", workbook, ...PROJECT_ARG,];
	mark = fake.requests.length;
	const plan = await run([...excel, "--plan",],);
	assert.equal(fake.requests.length, mark, "XLSX plan contacted DSS",);
	assert.equal(plan.format, "xlsx",);
	assert(
		plan.requests.some(({ method, endpoint, },) =>
			method === "POST" && endpoint.endsWith(`/${DETECT_EXCEL}`,),
		),
	);
	const imported = await run(excel,);
	assert.equal(imported.format, "xlsx",);
	assert.equal(imported.normalized, false,);
	assert.equal(imported.schemaSource, "detected",);
	assert.deepEqual(imported.columns, WORKBOOK_COLUMNS,);
	assert.equal(fake.datasets.get("purchase_excel",).formatType, "excel",);
	assert.deepEqual(fake.datasets.get("purchase_excel",).schema.columns, WORKBOOK_COLUMNS,);
	assert(
		fake.requests.slice(mark,).some(({ path: requestPath, },) => requestPath === FUTURE_PATH,),
		"XLSX import never read the format-detection future",
	);
	assert.deepEqual(
		new Uint8Array(await fake.uploads.get("purchase_excel",).arrayBuffer(),),
		await Bun.file(workbook,).bytes(),
		"XLSX upload rewrote the workbook bytes",
	);
}

async function checkAdmin(run, fake,) {
	const mark = fake.requests.length;
	const general = await run(["admin", "get-general-settings",],);
	assert.equal(general.ldapSettings.enabled, false,);
	assert.equal(general.ldapSettings.bindPassword, "[redacted]",);
	assert(
		!JSON.stringify(general,).includes(ADMIN_SECRET,),
		"admin settings exposed the stored password",
	);

	const previewSecret = "smoke-proposed-ldap-password";
	const change = [
		"admin",
		"save-general-settings",
		"--data",
		JSON.stringify({ ldapSettings: { enabled: true, bindPassword: previewSecret, }, },),
	];
	const dryRun = await run([...change, "--dry-run",],);
	assert.equal(dryRun.dryRun, true,);
	assert.deepEqual(
		new Set(dryRun.changed,),
		new Set(["ldapSettings.enabled", "ldapSettings.bindPassword",],),
	);
	assert(
		!JSON.stringify(dryRun,).includes(previewSecret,),
		"admin preview exposed the proposed password",
	);
	assert.deepEqual(fake.requests.slice(mark,), [
		{ method: "GET", path: ADMIN_SETTINGS, },
		{ method: "GET", path: ADMIN_SETTINGS, },
	], "admin read and preview should only read settings",);
}

async function checkApp(run, fake,) {
	const { manifestHash, } = await run(["app", "manifest-version", ...PROJECT_ARG,],);
	assert.match(manifestHash, /^[a-f0-9]{64}$/,);
	const original = fake.state.manifest;
	const tile = { type: "SCENARIO_RUN", scenarioId: SCENARIO_ID, title: "Prepare orders", };
	const args = [
		"app",
		"tile-add",
		"--data",
		JSON.stringify({ section: 0, tile, },),
		"--expect-hash",
		manifestHash,
		...PROJECT_ARG,
	];
	let mark = fake.requests.length;
	const plan = await run([...args, "--plan",],);
	assert.equal(plan.exact, false,);
	assert.equal(fake.requests.length, mark, "app tile plan contacted DSS",);
	const dryRun = await run([...args, "--dry-run",],);
	assert.equal(dryRun.outcome, "dry-run",);
	assert.equal(dryRun.changed, true,);
	assert.equal(dryRun.beforeHash, manifestHash,);
	assert.deepEqual(writes(fake, mark,), [], "app tile dry-run wrote to DSS",);

	mark = fake.requests.length;
	const applied = await run(args,);
	assert.equal(applied.outcome, "persisted",);
	assert.equal(applied.beforeHash, manifestHash,);
	assert.notEqual(applied.afterHash, manifestHash,);
	assert.deepEqual(writes(fake, mark,), [{ method: "PUT", path: MANIFEST_PATH, },],);
	const expected = structuredClone(original,);
	expected.homepageSections[0].tiles.push(tile,);
	assert.deepEqual(
		fake.state.manifest,
		expected,
		"app changed the wrong tile or lost unrelated manifest fields",
	);
	const saved = await run(["app", "manifest-version", ...PROJECT_ARG,],);
	assert.equal(
		saved.manifestHash,
		applied.afterHash,
		"saved manifest hash must come from persisted content",
	);

	mark = fake.requests.length;
	const stale = await run(args, 1,);
	assert.equal(stale.code, "validation_failed",);
	assert.equal(stale.details.expectedHash, manifestHash,);
	assert.equal(stale.details.actualHash, saved.manifestHash,);
	assert.deepEqual(writes(fake, mark,), [], "stale app edit sent a write",);
	assert.deepEqual(fake.state.manifest, expected, "stale app edit changed the stored manifest",);
}

async function checkEnvironment(run, fake,) {
	const mark = fake.requests.length;
	fake.unavailable.set("/public/api/admin/code-envs", 403,);
	fake.unavailable.set("/public/api/admin/licensing/status", 404,);
	const report = await run(["environment", "report",],);
	assert.equal(report.readOnly, true,);
	assert.equal(report.projectKey, null, "environment report should work without a project",);
	assert.equal(report.version.data.dssVersion, DSS_VERSION,);
	assert.equal(report.codeEnvs.status, "permission_denied",);
	assert.equal(report.license.status, "not_available",);
	const text = JSON.stringify(report,);
	assert(text.includes("orders-storage",), "environment report lost the accessible connection",);
	assert(
		!text.includes(CONNECTION_SECRET,) && !text.includes(ERROR_DETAIL,),
		"environment report exposed private DSS fields",
	);
	assert.deepEqual(writes(fake, mark,), [], "environment report wrote to DSS",);
}

async function checkProjectDoctor(run, fake,) {
	const mark = fake.requests.length;
	fake.unavailable.set(`${PROJECT_PATH}/recipes`, 404,);
	fake.unavailable.set(`${PROJECT_PATH}/scenarios`, 403,);
	const report = await run(["project", "doctor", ...PROJECT_ARG,],);
	assert.equal(report.projectKey, PROJECT,);
	assert.equal(report.status, "partial",);
	for (
		const [id, reason, httpStatus,] of [
			["recipes", "not_found", 404,],
			["scenarios", "forbidden", 403,],
		]
	) {
		const check = report.checks.find((entry,) => entry.id === id,);
		assert.equal(check.status, "unavailable",);
		assert.equal(check.complete, false,);
		assert.deepEqual(
			check.issues,
			[],
			"unreadable endpoints should not be reported as broken objects",
		);
		assert(
			check.unverified.some((entry,) => entry.reason === reason && entry.httpStatus === httpStatus,),
		);
	}
	assert.deepEqual(writes(fake, mark,), [], "project doctor wrote to DSS",);
}

export async function checkPackagedFeatures(cli, cwd,) {
	fs.mkdirSync(cwd,);
	const fake = startFakeDss();
	try {
		const run = (args, exit,) => runCli(cli, cwd, fake.url, args, exit,);
		await checkImports(run, fake, cwd,);
		await checkAdmin(run, fake,);
		await checkApp(run, fake,);
		await checkEnvironment(run, fake,);
		await checkProjectDoctor(run, fake,);
		assert.deepEqual(fake.unexpected, [], "packaged CLI called an unexpected DSS endpoint",);
	} finally {
		await fake.stop();
	}
}
