import { describe, expect, it, } from "bun:test";
import { mkdtemp, readFile, rm, } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse, } from "node:http";
import { type AddressInfo, } from "node:net";
import { tmpdir, } from "node:os";
import { join, } from "node:path";
import { DataikuClient, } from "../src/client.js";
import {
	type ExternalModelVersionEvaluateRequest,
	SavedModelsResource,
} from "../src/resources/saved-models.js";
import { writeResponseToFile, } from "../src/utils/response-file.js";
import { savedModelIncarnationHash, } from "../src/utils/saved-model-incarnation.js";

async function readBody(req: IncomingMessage,): Promise<Buffer> {
	const chunks: Buffer[] = [];
	for await (const chunk of req) {
		chunks.push(chunk as Buffer,);
	}
	return Buffer.concat(chunks,);
}

function sendJson(res: ServerResponse, body: unknown, status = 200,): void {
	res.statusCode = status;
	res.setHeader("Content-Type", "application/json",);
	res.end(JSON.stringify(body,),);
}

function createClient(url: string, retries = 4,): DataikuClient {
	return new DataikuClient({
		url,
		apiKey: "test-key",
		projectKey: "TEST",
		retryMaxAttempts: retries,
	},);
}

async function withServer(
	handler: (req: IncomingMessage, res: ServerResponse,) => Promise<void> | void,
	run: (url: string,) => Promise<void>,
): Promise<void> {
	const server = createServer((req, res,) => {
		void Promise.resolve(handler(req, res,),).catch((error: unknown,) => {
			res.statusCode = 500;
			res.end(error instanceof Error ? error.message : String(error,),);
		},);
	},);

	await new Promise<void>((resolvePromise, rejectPromise,) => {
		server.listen(0, "127.0.0.1", (error?: Error,) => {
			if (error) {
				rejectPromise(error,);
				return;
			}
			resolvePromise();
		},);
	},);

	const { port, } = server.address() as AddressInfo;
	const url = `http://127.0.0.1:${String(port,)}`;
	try {
		await run(url,);
	} finally {
		await new Promise<void>((resolvePromise, rejectPromise,) => {
			server.close((error,) => {
				if (error) {
					rejectPromise(error,);
					return;
				}
				resolvePromise();
			},);
		},);
	}
}

async function withTempDir(run: (dir: string,) => Promise<void>,): Promise<void> {
	const dir = await mkdtemp(join(tmpdir(), "dss-savedmodel-test-",),);
	try {
		await run(dir,);
	} finally {
		await rm(dir, { recursive: true, force: true, },);
	}
}

const SM_PATH = "/public/api/projects/TEST/savedmodels/SM1";
const SM_COLLECTION_PATH = "/public/api/projects/TEST/savedmodels/";

/**
 * Focused regressions for genuinely uncertain edges only: the destructive
 * delete-versions transport (official-client POST, never retried), the
 * multipart shape of MLflow version import (archive bytes / zero-byte part +
 * folderRef/path query), and binary streaming exports written atomically.
 * Straightforward per-endpoint CRUD is covered by throwaway smoke, not here.
 */
describe("SavedModelsResource", () => {
	it("proves a cleanup create from collection delta and immutable identity", async () => {
		const requests: string[] = [];
		let collectionReads = 0;
		const details = {
			id: "SM1",
			name: "Proxy",
			projectKey: "TEST",
			savedModelType: "PROXY_MODEL",
			creationTag: { lastModifiedOn: 1_700_000_000_000, versionNumber: 1, },
		};
		await withServer(async (req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			if (req.method === "GET" && req.url === SM_COLLECTION_PATH) {
				collectionReads++;
				sendJson(res, collectionReads === 1 ? [] : [{ id: "SM1", name: "Proxy", },],);
				return;
			}
			if (req.method === "POST" && req.url === SM_COLLECTION_PATH) {
				await readBody(req,);
				sendJson(res, { id: "SM1", projectKey: "TEST", },);
				return;
			}
			if (req.method === "GET" && req.url === SM_PATH) {
				sendJson(res, details,);
				return;
			}
			res.statusCode = 500;
			res.end("unexpected request",);
		}, async (url,) => {
			const resource = new SavedModelsResource(createClient(url,),);
			const receipt = await resource.createExternalForCleanup({
				savedModelType: "PROXY_MODEL",
				name: "Proxy",
				proxyModelConfiguration: { protocol: "sagemaker", },
			},);
			expect(receipt,).toMatchObject({
				id: "SM1",
				name: "Proxy",
				projectKey: "TEST",
				savedModelIncarnationHash: savedModelIncarnationHash("TEST", "SM1", details,),
			},);
		},);
		expect(requests,).toEqual([
			`GET ${SM_COLLECTION_PATH}`,
			`POST ${SM_COLLECTION_PATH}`,
			`GET ${SM_COLLECTION_PATH}`,
			`GET ${SM_PATH}`,
		],);
	});

	it("rejects a cleanup receipt that selects a pre-existing model", async () => {
		const requests: string[] = [];
		await withServer(async (req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			if (req.method === "GET") {
				sendJson(res, [{ id: "VICTIM", name: "Existing", projectKey: "TEST", },],);
				return;
			}
			await readBody(req,);
			sendJson(res, { id: "VICTIM", projectKey: "TEST", },);
		}, async (url,) => {
			const resource = new SavedModelsResource(createClient(url,),);
			await expect(resource.createExternalForCleanup({
				savedModelType: "MLFLOW_PYFUNC",
				name: "New model",
			},),).rejects.toMatchObject({ code: "ambiguous_outcome", });
		},);
		expect(requests,).toEqual([`GET ${SM_COLLECTION_PATH}`, `POST ${SM_COLLECTION_PATH}`,],);
	});

	it("rejects a cleanup receipt whose response overrides the requested project", async () => {
		await withServer((req, res,) => {
			if (req.method === "GET") {
				sendJson(res, [],);
				return;
			}
			sendJson(res, { id: "SM1", projectKey: "OTHER", },);
		}, async (url,) => {
			const resource = new SavedModelsResource(createClient(url,),);
			await expect(resource.createExternalForCleanup({
				savedModelType: "MLFLOW_PYFUNC",
				name: "New model",
			}, "TEST",),).rejects.toMatchObject({ code: "ambiguous_outcome", });
		},);
	});

	it("deletes versions via the official-client POST body exactly once despite client retries", async () => {
		const requests: string[] = [];
		let observedBody: unknown;
		await withServer(async (req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			observedBody = JSON.parse((await readBody(req,)).toString(),);
			res.statusCode = 204;
			res.end();
		}, async (url,) => {
			// Client configured with 4 retries: deleteVersions must still send exactly one attempt.
			const resource = new SavedModelsResource(createClient(url, 4,),);
			await expect(resource.deleteVersions(["v1", "v2",], { removeIntermediate: false, }, "SM1",),)
				.resolves.toBeUndefined();
		},);
		expect(requests,).toEqual([`POST ${SM_PATH}/actions/delete-versions`,],);
		expect(observedBody,).toEqual({ versions: ["v1", "v2",], removeIntermediate: false, },);
	});

	it("defaults removeIntermediate to true and rejects an empty version list", async () => {
		let observedBody: unknown;
		await withServer(async (req, res,) => {
			observedBody = JSON.parse((await readBody(req,)).toString(),);
			res.statusCode = 204;
			res.end();
		}, async (url,) => {
			const resource = new SavedModelsResource(createClient(url,),);
			await expect(resource.deleteVersions(["v9",], undefined, "SM1",),).resolves.toBeUndefined();
			await expect(resource.deleteVersions([], undefined, "SM1",),).rejects.toThrow("versions",);
		},);
		expect(observedBody,).toEqual({ versions: ["v9",], removeIntermediate: true, },);
	});

	it("uploads a local MLflow archive as multipart with the documented query parameters", async () => {
		await withTempDir(async (dir,) => {
			const archive = join(dir, "model.zip",);
			const archiveBytes = new Uint8Array([0x50, 0x4b, 0x03, 0x04, 1, 2, 3,],);
			await Bun.write(archive, archiveBytes,);
			const requests: string[] = [];
			let observedContentType = "";
			let observedBody: Buffer = Buffer.alloc(0,);

			await withServer(async (req, res,) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
				observedContentType = req.headers["content-type"] ?? "";
				observedBody = await readBody(req,);
				sendJson(res, { imported: true, },);
			}, async (url,) => {
				const resource = new SavedModelsResource(createClient(url,),);
				await expect(resource.importMlflowVersion(archive, "v1", {
					codeEnvName: "py-env",
					containerExecConfigName: "NONE",
					setActive: false,
					binaryClassificationThreshold: 0.3,
				}, "SM1",),).resolves.toEqual({ imported: true, },);
			},);

			expect(requests,).toEqual([
				`POST ${SM_PATH}/versions/v1?codeEnvName=py-env&containerExecConfigName=NONE&setActive=false&binaryClassificationThreshold=0.3`,
			],);
			expect(observedContentType,).toContain("multipart/form-data",);
			const bodyText = observedBody.toString("latin1",);
			expect(bodyText,).toContain('filename="model.zip"',);
			// The archive bytes must survive the multipart framing intact.
			expect(observedBody.includes(Buffer.from(archiveBytes,),),).toBe(true,);
		},);
	});

	it("rejects a local archive path that does not exist without sending a request", async () => {
		const requests: string[] = [];
		await withServer((_req, res,) => {
			requests.push(`${_req.method ?? ""} ${_req.url ?? ""}`,);
			sendJson(res, {},);
		}, async (url,) => {
			const resource = new SavedModelsResource(createClient(url,),);
			await expect(
				resource.importMlflowVersion("/nonexistent/path.zip", "v1", undefined, "SM1",),
			).rejects.toThrow("not found",);
		},);
		expect(requests,).toEqual([],);
	});

	it("imports from a managed folder with a zero-byte file part and folderRef/path query", async () => {
		const requests: string[] = [];
		let observedBody: Buffer = Buffer.alloc(0,);
		let observedContentType = "";

		await withServer(async (req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			observedContentType = req.headers["content-type"] ?? "";
			observedBody = await readBody(req,);
			sendJson(res, { imported: true, },);
		}, async (url,) => {
			const resource = new SavedModelsResource(createClient(url,),);
			await expect(resource.importMlflowVersionFromFolder(
				"OTHER.FOLDERID",
				"/artifacts/model",
				"v2",
				{ codeEnvName: "INHERIT", },
				"SM1",
			),).resolves.toEqual({ imported: true, },);
		},);

		expect(requests,).toEqual([
			`POST ${SM_PATH}/versions/v2?codeEnvName=INHERIT&containerExecConfigName=NONE&setActive=true&binaryClassificationThreshold=0.5&folderRef=OTHER.FOLDERID&path=%2Fartifacts%2Fmodel`,
		],);
		expect(observedContentType,).toContain("multipart/form-data",);
		const bodyText = observedBody.toString("latin1",);
		// Backend-mandated multipart: one field part named "file", zero bytes,
		// WITHOUT a filename parameter — exactly the official Python client's
		// files={"file": (None, None)} shape (a filename=, even empty, is
		// rejected by the endpoint).
		expect(bodyText,).toContain('name="file"',);
		expect(bodyText,).not.toContain('name="file"; filename=',);
		const partMatch = bodyText.match(/name="file"[^\r\n]*(?:\r\n[^\r\n]+)*\r\n\r\n/,);
		expect(partMatch,).not.toBeNull();
		// The part body is empty: after the header terminator comes a CRLF then
		// the closing boundary — i.e. zero content bytes were sent.
		const afterPart = bodyText.slice(bodyText.indexOf(partMatch![0],) + partMatch![0].length,);
		expect(afterPart.startsWith("\r\n--",),).toBe(true,);
	});

	it("defaults the container exec config to NONE when omitted on both import paths", async () => {
		// DSS resolves the container exec config as LOCAL-CONFIG (NONE) for an
		// external caller; both import paths must send that default rather than
		// dropping the parameter or inheriting a container config.
		const requests: string[] = [];
		await withTempDir(async (dir,) => {
			const archive = join(dir, "model.zip",);
			await Bun.write(archive, new Uint8Array([0x50, 0x4b, 0x03, 0x04,],),);
			await withServer(async (req, res,) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
				await readBody(req,);
				sendJson(res, { imported: true, },);
			}, async (url,) => {
				const resource = new SavedModelsResource(createClient(url,),);
				await resource.importMlflowVersion(archive, "v1", undefined, "SM1",);
				await resource.importMlflowVersionFromFolder(
					"OTHER.FOLDERID",
					"/artifacts/model",
					"v2",
					undefined,
					"SM1",
				);
			},);
		},);

		expect(requests,).toEqual([
			`POST ${SM_PATH}/versions/v1?codeEnvName=INHERIT&containerExecConfigName=NONE&setActive=true&binaryClassificationThreshold=0.5`,
			`POST ${SM_PATH}/versions/v2?codeEnvName=INHERIT&containerExecConfigName=NONE&setActive=true&binaryClassificationThreshold=0.5&folderRef=OTHER.FOLDERID&path=%2Fartifacts%2Fmodel`,
		],);
	});

	it("passes an explicit INHERIT container exec config through on both import paths", async () => {
		const requests: string[] = [];
		await withTempDir(async (dir,) => {
			const archive = join(dir, "model.zip",);
			await Bun.write(archive, new Uint8Array([0x50, 0x4b, 0x03, 0x04,],),);
			await withServer(async (req, res,) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
				await readBody(req,);
				sendJson(res, { imported: true, },);
			}, async (url,) => {
				const resource = new SavedModelsResource(createClient(url,),);
				await resource.importMlflowVersion(archive, "v1", {
					containerExecConfigName: "INHERIT",
				}, "SM1",);
				await resource.importMlflowVersionFromFolder(
					"OTHER.FOLDERID",
					"/artifacts/model",
					"v2",
					{ containerExecConfigName: "INHERIT", },
					"SM1",
				);
			},);
		},);

		expect(requests,).toEqual([
			`POST ${SM_PATH}/versions/v1?codeEnvName=INHERIT&containerExecConfigName=INHERIT&setActive=true&binaryClassificationThreshold=0.5`,
			`POST ${SM_PATH}/versions/v2?codeEnvName=INHERIT&containerExecConfigName=INHERIT&setActive=true&binaryClassificationThreshold=0.5&folderRef=OTHER.FOLDERID&path=%2Fartifacts%2Fmodel`,
		],);
	});

	it("streams the scoring jar through multipart-safe binary framing to a file", async () => {
		// Bytes chosen to include a CRLF pair and boundary-ish content so a
		// corrupting re-framing would corrupt the output.
		const jarBytes = new Uint8Array([0x50, 0x4b, 0x01, 0x02, 0x0d, 0x0a, 0xff, 0x00, 0xab,],);
		const requests: string[] = [];
		await withTempDir(async (dir,) => {
			await withServer((req, res,) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
				res.setHeader("Content-Type", "application/java-archive",);
				res.end(Buffer.from(jarBytes,),);
			}, async (url,) => {
				const resource = new SavedModelsResource(createClient(url,),);
				const res2 = await resource.downloadScoringJar(
					{ fullClassName: "model.Model", includeLibs: false, },
					"SM1",
					"v1",
				);
				expect(res2.status,).toBe(200,);
				const out = join(dir, "scoring.jar",);
				const bytes = await writeResponseToFile(out, res2,);
				expect(bytes,).toBe(jarBytes.byteLength,);
				// Byte-exact: binary export must not be re-encoded.
				const written = await readFile(out,);
				expect([...written,],).toEqual([...jarBytes,],);
			},);
		},);
		expect(requests,).toEqual([
			`GET ${SM_PATH}/versions/v1/scoring-jar?fullClassName=model.Model&includeLibs=false`,
		],);
	});

	it("sends the required containerExecConfigName query on external-metadata PUT", async () => {
		// Live DSS 15 requires the parameter (400 "Required request parameter
		// 'containerExecConfigName' not present" without it); for an external
		// API caller the container exec config resolves as LOCAL-CONFIG ->
		// NONE, which is what an omitted option sends.
		const requests: string[] = [];
		const bodies: unknown[] = [];
		await withServer(async (req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			bodies.push(JSON.parse((await readBody(req,)).toString(),),);
			res.statusCode = 204;
			res.end();
		}, async (url,) => {
			const resource = new SavedModelsResource(createClient(url,),);
			await resource.externalMetadataPut("SM1", "v1", { targetColumnName: "churn_flag", },);
			await resource.externalMetadataPut(
				"SM1",
				"v1",
				{ targetColumnName: "churn_flag", },
				{ containerExecConfigName: "my config", },
			);
		},);

		expect(requests,).toEqual([
			`PUT ${SM_PATH}/versions/v1/external-ml/metadata?containerExecConfigName=NONE`,
			`PUT ${SM_PATH}/versions/v1/external-ml/metadata?containerExecConfigName=my%20config`,
		],);
		expect(bodies,).toEqual([
			{ targetColumnName: "churn_flag", },
			{ targetColumnName: "churn_flag", },
		],);
	});

	it("defaults the evaluate-version body container exec config to NONE without mutating the caller request", async () => {
		// DSS 15 resolves the container exec config as LOCAL-CONFIG (NONE) for
		// an external caller: the SDK must send NONE when the request omits it,
		// pass an explicit value (including INHERIT) through unchanged, and
		// never add the default to the caller's own object.
		const requests: string[] = [];
		const bodies: unknown[] = [];
		await withServer(async (req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			bodies.push(JSON.parse((await readBody(req,)).toString(),),);
			sendJson(res, { evaluated: true, },);
		}, async (url,) => {
			const resource = new SavedModelsResource(createClient(url,),);
			const request: ExternalModelVersionEvaluateRequest = { datasetRef: "PROJ.ds", };
			await resource.evaluateVersion(request, undefined, "SM1", "v1",);
			expect("containerExecConfigName" in request,).toBe(false,);
			await resource.evaluateVersion(
				{ datasetRef: "PROJ.ds", containerExecConfigName: "INHERIT", },
				undefined,
				"SM1",
				"v1",
			);
		},);

		expect(requests,).toEqual([
			`POST ${SM_PATH}/versions/v1/external-ml/actions/evaluate?useOptimalThreshold=true&skipExpensiveReports=true`,
			`POST ${SM_PATH}/versions/v1/external-ml/actions/evaluate?useOptimalThreshold=true&skipExpensiveReports=true`,
		],);
		expect(bodies,).toEqual([
			{ datasetRef: "PROJ.ds", containerExecConfigName: "NONE", },
			{ datasetRef: "PROJ.ds", containerExecConfigName: "INHERIT", },
		],);
	});
});

describe("SavedModelsResource.list", () => {
	it("counts versions DSS reports as 0 and drops its placeholder zero timestamps", async () => {
		const requests: string[] = [];
		// DSS 15's project list answers 0 for every count and timestamp, even for trained models.
		const listed = [
			{
				id: "SM1",
				name: "gbt",
				projectKey: "TEST",
				versionsCount: 0,
				createdOn: 0,
				lastModifiedOn: 0,
			},
			{
				id: "SM2",
				name: "fresh",
				projectKey: "TEST",
				versionsCount: 0,
				createdOn: 0,
				lastModifiedOn: 0,
			},
			{ id: "SM3", name: "shared", projectKey: "OTHER", versionsCount: 0, },
			{
				id: "SM4",
				name: "counted",
				projectKey: "TEST",
				versionsCount: 2,
				createdOn: 1_700_000_000_000,
			},
		];
		const versions: Record<string, unknown[]> = {
			"/public/api/projects/TEST/savedmodels/SM1/versions": [
				{ id: "v1", active: false, },
				{ id: "v2", active: false, },
				{ id: "v3", active: true, },
			],
			"/public/api/projects/TEST/savedmodels/SM2/versions": [],
			"/public/api/projects/OTHER/savedmodels/SM3/versions": [{ id: "v1", active: true, },],
		};
		await withServer((req, res,) => {
			const path = req.url ?? "";
			requests.push(`${req.method ?? ""} ${path}`,);
			if (path === "/public/api/projects/TEST/savedmodels/") {
				sendJson(res, listed,);
				return;
			}
			const answer = versions[path];
			if (answer) sendJson(res, answer,);
			else sendJson(res, { message: `unexpected ${path}`, }, 404,);
		}, async (url,) => {
			await expect(new SavedModelsResource(createClient(url,),).list(),).resolves.toEqual([
				{ id: "SM1", name: "gbt", projectKey: "TEST", versionsCount: 3, },
				{ id: "SM2", name: "fresh", projectKey: "TEST", versionsCount: 0, },
				{ id: "SM3", name: "shared", projectKey: "OTHER", versionsCount: 1, },
				{
					id: "SM4",
					name: "counted",
					projectKey: "TEST",
					versionsCount: 2,
					createdOn: 1_700_000_000_000,
				},
			],);
		},);

		expect(requests.sort(),).toEqual([
			"GET /public/api/projects/OTHER/savedmodels/SM3/versions",
			"GET /public/api/projects/TEST/savedmodels/",
			"GET /public/api/projects/TEST/savedmodels/SM1/versions",
			"GET /public/api/projects/TEST/savedmodels/SM2/versions",
		],);
	});
});
