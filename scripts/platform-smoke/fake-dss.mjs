import assert from "node:assert/strict";

const API = "/public/api";
export const PROJECT = "SMOKE";
export const PROJECT_PATH = `${API}/projects/${PROJECT}`;
export const DATASETS_PATH = `${PROJECT_PATH}/datasets`;
export const MANIFEST_PATH = `${PROJECT_PATH}/app-manifest`;
export const DETECT_EXCEL = "actions/testAndDetectSettings/fsLike";
export const FUTURE_PATH = `${API}/futures/detect-workbook`;
export const DSS_VERSION = "15.0.0";
export const API_KEY = "local-smoke-key";
export const ERROR_DETAIL = "smoke-private-dss-error-detail";
export const ADMIN_SECRET = "smoke-private-ldap-password";
export const CONNECTION_SECRET = "smoke-private-storage-password";

export const SCENARIO_ID = "PREPARE_ORDERS";
export const WORKBOOK_COLUMNS = [
	{ name: "event_id", type: "string", },
	{ name: "quantity", type: "bigint", },
];

const json = (body, status = 200,) =>
	Response.json(body, { status, headers: { "DSS-Version": DSS_VERSION, }, },);

/** A stateful public-API fake. Only the test can change the allowed route responses. */
export function startFakeDss() {
	const requests = [];
	const unexpected = [];
	const unavailable = new Map();
	const datasets = new Map([["orders", { name: "orders", type: "Filesystem", },],],);
	const uploads = new Map();
	let workbookDetectionStarted = false;
	const state = {
		manifest: {
			id: "orders-app",
			projectAppType: "APP_TEMPLATE",
			version: "1.0",
			homepageSections: [{
				description: "About these orders",
				tiles: [{ type: "FUTURE_TILE_TYPE", opaque: { title: "Keep me", }, },],
			},],
		},
	};

	const reads = new Map([
		[`${API}/auth/info`, { authIdentifier: "smoke-user", },],
		[`${API}/projects`, [{ projectKey: PROJECT, name: "Smoke project", },],],
		[PROJECT_PATH, { projectKey: PROJECT, name: "Smoke project", projectAppType: "APP_TEMPLATE", },],
		[`${PROJECT_PATH}/settings`, { projectAppType: "APP_TEMPLATE", },],
		[`${PROJECT_PATH}/scenarios`, [{ id: SCENARIO_ID, name: "Prepare orders", },],],
		[`${PROJECT_PATH}/managedfolders`, [],],
		[`${PROJECT_PATH}/savedmodels`, [],],
		[`${PROJECT_PATH}/evaluationstores`, [],],
		[`${PROJECT_PATH}/streamingendpoints`, [],],
		[`${PROJECT_PATH}/variables`, { standard: {}, local: {}, },],
		[`${API}/connections/get-names`, ["orders-storage",],],
		[`${API}/admin/connections`, {
			"orders-storage": {
				type: "Filesystem",
				allowWrite: true,
				params: { password: CONNECTION_SECRET, },
			},
		},],
		[`${API}/admin/general-settings`, {
			ldapSettings: { enabled: false, bindPassword: ADMIN_SECRET, },
		},],
	],);

	const server = Bun.serve({
		port: 0,
		hostname: "127.0.0.1",
		async fetch(req,) {
			const path = new URL(req.url,).pathname.replace(/\/$/, "",);
			const method = req.method;
			requests.push({ method, path, },);
			const auth = req.headers.get("authorization",);
			if (auth !== `Bearer ${API_KEY}` && auth !== `Basic ${btoa(`${API_KEY}:`,)}`) {
				unexpected.push(`${method} ${path}: missing smoke credentials`,);
				return json({ errorType: "UnauthorizedException", message: "Unauthorized", }, 401,);
			}

			if (method === "GET" && unavailable.has(path,)) {
				const status = unavailable.get(path,);
				return json({
					errorType: status === 403 ? "UnauthorizedException" : "NotFoundException",
					message: ERROR_DETAIL,
				}, status,);
			}
			if (method === "GET" && reads.has(path,)) return json(reads.get(path,),);
			if (method === "GET" && path === MANIFEST_PATH) return json(state.manifest,);
			if (method === "PUT" && path === MANIFEST_PATH) {
				state.manifest = await req.json();
				return new Response(null, { status: 204, },);
			}
			if (method === "GET" && path === DATASETS_PATH) return json([...datasets.values(),],);
			if (method === "POST" && path === DATASETS_PATH) {
				const settings = await req.json();
				if (datasets.has(settings.name,)) return json({ message: "Dataset already exists", }, 409,);
				datasets.set(settings.name, { ...settings, schema: { columns: [], }, },);
				return json({},);
			}
			if (method === "GET" && path === FUTURE_PATH && workbookDetectionStarted) {
				return json({
					jobId: "detect-workbook",
					hasResult: true,
					alive: false,
					result: {
						format: {
							ok: true,
							type: "excel",
							params: { sheets: "*", parseHeaderRow: true, },
							schemaDetection: { newSchema: { columns: WORKBOOK_COLUMNS, }, },
						},
					},
				},);
			}
			if (path.startsWith(`${DATASETS_PATH}/`,)) {
				const [name, ...parts] = path.slice(DATASETS_PATH.length + 1,).split("/",);
				const dataset = datasets.get(name,);
				const suffix = parts.join("/",);
				if (dataset) {
					if (suffix === "" && method === "GET") return json(dataset,);
					if (suffix === "" && method === "PUT") {
						datasets.set(name, await req.json(),);
						return json({},);
					}
					if (suffix === "schema" && method === "PUT") {
						dataset.schema = await req.json();
						return json({},);
					}
					if (suffix === "uploaded/files" && method === "GET") {
						const file = uploads.get(name,);
						return json(file ? [{ filename: file.name, length: file.size, },] : [],);
					}
					if (suffix === "uploaded/files" && method === "POST") {
						const file = (await req.formData()).get("file",);
						assert(file instanceof File, "Expected a multipart file upload",);
						uploads.set(name, file,);
						return new Response(null, { status: 204, },);
					}
					if (suffix === DETECT_EXCEL && method === "POST" && uploads.has(name,)) {
						workbookDetectionStarted = true;
						return json({ jobId: "detect-workbook", hasResult: false, alive: true, },);
					}
				}
			}
			unexpected.push(`${method} ${path}`,);
			return json({ errorType: "NotFoundException", message: "Route outside the smoke model", }, 404,);
		},
	},);

	return {
		url: `http://127.0.0.1:${server.port}`,
		state,
		datasets,
		uploads,
		requests,
		unexpected,
		unavailable,
		stop: () => server.stop(true,),
	};
}
