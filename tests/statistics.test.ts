import { describe, expect, it } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { type AddressInfo } from "node:net";
import { DataikuClient } from "../src/client.js";
import { DataikuError } from "../src/errors.js";
import { StatisticsResource } from "../src/resources/statistics.js";

async function readBody(req: IncomingMessage): Promise<string> {
	let body = "";
	for await (const chunk of req) {
		body += chunk.toString();
	}
	return body;
}

function sendJson(res: ServerResponse, body: unknown, status = 200): void {
	res.statusCode = status;
	res.setHeader("Content-Type", "application/json");
	res.end(JSON.stringify(body));
}

function createClient(url: string): DataikuClient {
	return new DataikuClient({
		url,
		apiKey: "test-key",
		projectKey: "TEST",
	});
}

async function withServer(
	handler: (req: IncomingMessage, res: ServerResponse) => Promise<void> | void,
	run: (url: string) => Promise<void>,
): Promise<void> {
	const server = createServer((req, res) => {
		void Promise.resolve(handler(req, res)).catch((error: unknown) => {
			res.statusCode = 500;
			res.end(error instanceof Error ? error.message : String(error));
		});
	});

	await new Promise<void>((resolvePromise, rejectPromise) => {
		server.listen(0, "127.0.0.1", (error?: Error) => {
			if (error) {
				rejectPromise(error);
				return;
			}
			resolvePromise();
		});
	});

	const { port } = server.address() as AddressInfo;
	const url = `http://127.0.0.1:${String(port)}`;
	try {
		await run(url);
	} finally {
		await new Promise<void>((resolvePromise, rejectPromise) => {
			server.close((error) => {
				if (error) {
					rejectPromise(error);
					return;
				}
				resolvePromise();
			});
		});
	}
}

describe("StatisticsResource", () => {
	it("lists dataset worksheets from the bare array endpoint", async () => {
		const worksheets = [{ id: "worksheet-1", name: "EDA" }, { id: "worksheet-2" }];
		const requests: string[] = [];

		await withServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(res, worksheets);
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				await expect(resource.listWorksheets("orders/table")).resolves.toEqual(worksheets);
			},
		);

		expect(requests).toEqual([
			"GET /public/api/projects/TEST/datasets/orders%2Ftable/statistics/worksheets/",
		]);
	});

	it("gets worksheets with encoded dataset, worksheet, and project ids", async () => {
		const worksheet = { id: "worksheet/slash", name: "Stats", rootCard: { type: "container" } };
		const requests: string[] = [];
		const expectedRequest =
			"GET /public/api/projects/ALT%2FPROJECT/datasets/orders%20table" +
			"/statistics/worksheets/worksheet%2Fslash";

		await withServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(res, worksheet);
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				await expect(
					resource.getWorksheet("orders table", "worksheet/slash", "ALT/PROJECT"),
				).resolves.toEqual(worksheet);
			},
		);

		expect(requests).toEqual([expectedRequest]);
	});

	it("creates worksheets by posting the supplied definition", async () => {
		const body = {
			name: "My worksheet",
			dataSpec: {
				inputDatasetSmartName: "orders",
				datasetSelection: {
					partitionSelectionMethod: "ALL",
					maxRecords: 30000,
					samplingMethod: "FULL",
				},
			},
		};
		const created = { id: "worksheet-1", ...body };
		let observedMethod = "";
		let observedPath = "";
		let observedBody: unknown;

		await withServer(
			async (req, res) => {
				observedMethod = req.method ?? "";
				observedPath = req.url ?? "";
				observedBody = JSON.parse(await readBody(req));
				sendJson(res, created);
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				await expect(resource.createWorksheet("orders", body)).resolves.toEqual(created);
			},
		);

		expect(observedMethod).toBe("POST");
		expect(observedPath).toBe("/public/api/projects/TEST/datasets/orders/statistics/worksheets/");
		expect(observedBody).toEqual(body);
	});

	it("rejects worksheet definitions missing dataSpec.datasetSelection before POSTing", async () => {
		const requests: string[] = [];

		await withServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				res.statusCode = 500;
				res.end("unexpected request");
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				await expect(
					resource.createWorksheet("orders", {
						name: "Missing dataset selection",
						dataSpec: { inputDatasetSmartName: "orders" },
					}),
				).rejects.toThrow("dataSpec.datasetSelection");
			},
		);

		expect(requests).toEqual([]);
	});

	it("updates worksheet definitions through PUT", async () => {
		const body = { id: "worksheet-1", name: "Renamed", rootCard: { cards: [] } };
		let observedMethod = "";
		let observedPath = "";
		let observedBody: unknown;

		await withServer(
			async (req, res) => {
				observedMethod = req.method ?? "";
				observedPath = req.url ?? "";
				observedBody = JSON.parse(await readBody(req));
				sendJson(res, body);
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				await expect(resource.updateWorksheet("orders", "worksheet-1", body)).resolves.toEqual(
					body,
				);
			},
		);

		expect(observedMethod).toBe("PUT");
		expect(observedPath).toBe(
			"/public/api/projects/TEST/datasets/orders/statistics/worksheets/worksheet-1",
		);
		expect(observedBody).toEqual(body);
	});

	it("deletes worksheets", async () => {
		const requests: string[] = [];
		const expectedRequest =
			"DELETE /public/api/projects/TEST/datasets/orders/statistics" +
			"/worksheets/worksheet%2Fdelete";

		await withServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				res.statusCode = 204;
				res.end();
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				await expect(
					resource.deleteWorksheet("orders", "worksheet/delete"),
				).resolves.toBeUndefined();
			},
		);

		expect(requests).toEqual([expectedRequest]);
	});

	it("runs cards and computations through worksheet action endpoints", async () => {
		const requests: string[] = [];
		const bodies: unknown[] = [];
		const runCardRequest =
			"POST /public/api/projects/TEST/datasets/orders/statistics" +
			"/worksheets/worksheet-1/actions/run-card";
		const runComputationRequest =
			"POST /public/api/projects/TEST/datasets/orders/statistics" +
			"/worksheets/worksheet-1/actions/run-computation";

		await withServer(
			async (req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				bodies.push(JSON.parse(await readBody(req)));
				if (req.url?.endsWith("/actions/run-card")) {
					sendJson(res, { jobId: "job-card" });
					return;
				}
				sendJson(res, { jobId: "job-computation" });
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				await expect(
					resource.runCard("orders", "worksheet-1", { type: "univariate_header" }),
				).resolves.toEqual({
					jobId: "job-card",
				});
				await expect(
					resource.runComputation("orders", "worksheet-1", { type: "compute-card" }),
				).resolves.toEqual({
					jobId: "job-computation",
				});
			},
		);

		expect(requests).toEqual([runCardRequest, runComputationRequest]);
		expect(bodies).toEqual([{ type: "univariate_header" }, { type: "compute-card" }]);
	});

	it("runs a worksheet by first loading and submitting its root card", async () => {
		const requests: string[] = [];
		let observedBody: unknown;
		const runCardRequest =
			"POST /public/api/projects/TEST/datasets/orders/statistics" +
			"/worksheets/worksheet-1/actions/run-card";

		await withServer(
			async (req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				if (req.method === "GET") {
					sendJson(res, {
						id: "worksheet-1",
						rootCard: { type: "ks_test", columns: ["amount"] },
					});
					return;
				}
				observedBody = JSON.parse(await readBody(req));
				sendJson(res, { jobId: "job-root" });
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				await expect(resource.runWorksheet("orders", "worksheet-1")).resolves.toEqual({
					jobId: "job-root",
				});
			},
		);

		expect(requests).toEqual([
			"GET /public/api/projects/TEST/datasets/orders/statistics/worksheets/worksheet-1",
			runCardRequest,
		]);
		expect(observedBody).toEqual({ type: "ks_test", columns: ["amount"] });
	});
});

async function savedBodies(
	save: (resource: StatisticsResource) => Promise<unknown>,
): Promise<unknown[]> {
	const bodies: unknown[] = [];
	await withServer(
		async (req, res) => {
			bodies.push(JSON.parse(await readBody(req)));
			sendJson(res, { id: "worksheet-1" });
		},
		async (url) => {
			await save(new StatisticsResource(createClient(url)));
		},
	);
	return bodies;
}

describe("StatisticsResource worksheet root card", () => {
	const dataSpec = {
		inputDatasetSmartName: "orders",
		datasetSelection: {
			partitionSelectionMethod: "ALL",
			maxRecords: 30000,
			samplingMethod: "FULL",
		},
	};
	const univariate = {
		type: "univariate_header",
		xColumns: [{ name: "amount", type: "CONTINUOUS" }],
	};
	const correlation = {
		type: "correlation_matrix",
		columns: [
			{ name: "amount", type: "CONTINUOUS" },
			{ name: "qty", type: "CONTINUOUS" },
		],
		heatmapParams: {},
	};

	it("wraps a non-root card or a card array in the worksheet_root card DSS requires", async () => {
		const bodies = await savedBodies(async (resource) => {
			await resource.createWorksheet("orders", { name: "One", dataSpec, rootCard: univariate });
			await resource.createWorksheet("orders", {
				name: "Many",
				dataSpec,
				rootCard: [univariate, correlation],
			});
			await resource.updateWorksheet("orders", "worksheet-1", {
				id: "worksheet-1",
				name: "Updated",
				dataSpec,
				rootCard: correlation,
			});
		});

		expect(bodies).toEqual([
			{ name: "One", dataSpec, rootCard: { type: "worksheet_root", cards: [univariate] } },
			{
				name: "Many",
				dataSpec,
				rootCard: { type: "worksheet_root", cards: [univariate, correlation] },
			},
			{
				id: "worksheet-1",
				name: "Updated",
				dataSpec,
				rootCard: { type: "worksheet_root", cards: [correlation] },
			},
		]);
	});

	it("sends an existing worksheet_root card unchanged", async () => {
		const rootCard = {
			type: "worksheet_root",
			id: "root-1",
			confidenceLevel: 0.9,
			cards: [correlation],
		};
		const bodies = await savedBodies((resource) =>
			resource.createWorksheet("orders", { name: "Root", dataSpec, rootCard }),
		);
		expect(bodies).toEqual([{ name: "Root", dataSpec, rootCard }]);
	});

	it("rejects a root card that is neither a card nor a card array before saving", async () => {
		const bodies = await savedBodies(async (resource) => {
			await expect(
				resource.createWorksheet("orders", {
					name: "Bad",
					dataSpec,
					rootCard: "univariate_header" as unknown as Record<string, unknown>,
				}),
			).rejects.toMatchObject({
				code: "validation_failed",
				hint: expect.stringContaining("worksheet_root"),
			});
		});
		expect(bodies).toEqual([]);
	});

	it("reports DSS's null-checker rejection of a worksheet as a definite, non-retryable failure", async () => {
		const requests: string[] = [];
		await withServer(
			(req, res) => {
				requests.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(
					res,
					{
						errorType: "com.dataiku.dip.utils.NullChecker$UnexpectedNullValue",
						message:
							"Unexpected null property: rootCard.cards.0.heatmapParams (com.dataiku.dip.eda.worksheets.cards.CorrelationMatrixCard)",
					},
					500,
				);
			},
			async (url) => {
				const resource = new StatisticsResource(createClient(url));
				const { heatmapParams: _omitted, ...incomplete } = correlation;
				for (const save of [
					() => resource.createWorksheet("orders", { name: "Bad", dataSpec, rootCard: incomplete }),
					() =>
						resource.updateWorksheet("orders", "worksheet-1", {
							name: "Bad",
							dataSpec,
							rootCard: incomplete,
						}),
				]) {
					const error = await save().catch((caught: unknown) => caught);
					expect(error).toBeInstanceOf(DataikuError);
					expect(error).toMatchObject({
						status: 500,
						definiteFailure: true,
						retryable: false,
						category: "validation",
						message: expect.stringContaining("heatmapParams"),
						retryHint: expect.stringContaining("CONTINUOUS or CATEGORICAL"),
					});
				}
			},
		);
		expect(requests).toEqual([
			"POST /public/api/projects/TEST/datasets/orders/statistics/worksheets/",
			"PUT /public/api/projects/TEST/datasets/orders/statistics/worksheets/worksheet-1",
		]);
	});

	it("keeps other DSS failures of a worksheet save unchanged", async () => {
		await withServer(
			(_req, res) => {
				sendJson(res, { errorType: "java.lang.IllegalStateException", message: "boom" }, 500);
			},
			async (url) => {
				const error = await new StatisticsResource(createClient(url))
					.createWorksheet("orders", { name: "Any", dataSpec })
					.catch((caught: unknown) => caught);
				expect(error).toMatchObject({ status: 500, category: "transient", retryable: true });
				expect((error as DataikuError).definiteFailure).toBeUndefined();
			},
		);
	});
});
