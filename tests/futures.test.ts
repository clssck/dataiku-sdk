import { describe, expect, it, } from "bun:test";
import { DataikuClient, } from "../src/client.js";
import { DataikuError, } from "../src/errors.js";

interface FutureAnswer {
	status: number;
	body: unknown;
}

/** A DSS stand-in answering GET /public/api/futures/F with `answers` in order; records request paths. */
async function withFutureServer(
	answers: FutureAnswer[],
	run: (client: DataikuClient, requests: string[],) => Promise<void>,
): Promise<void> {
	const requests: string[] = [];
	const server = Bun.serve({
		hostname: "127.0.0.1",
		port: 0,
		fetch(request,) {
			const url = new URL(request.url,);
			requests.push(`${request.method} ${url.pathname}${url.search}`,);
			const answer = answers[Math.min(requests.length - 1, answers.length - 1,)];
			return typeof answer.body === "string"
				? new Response(answer.body, { status: answer.status, },)
				: Response.json(answer.body, { status: answer.status, },);
		},
	},);
	try {
		await run(new DataikuClient({ url: server.url.href, apiKey: "test-key", },), requests,);
	} finally {
		await server.stop(true,);
	}
}

const RESULT_SERIALIZATION_FAILURE: FutureAnswer = {
	status: 500,
	body: {
		errorType: "com.dataiku.dip.utils.NullChecker$UnexpectedNullValue",
		message:
			"Unexpected null property: heatmapParams (com.dataiku.dip.eda.worksheets.cards.CorrelationMatrixCard)",
	},
};
const UNKNOWN_FUTURE: FutureAnswer = {
	status: 400,
	body: { errorType: "java.lang.IllegalArgumentException", message: "No future by that id", },
};

describe("FuturesResource consuming reads", () => {
	it("surfaces DSS's error for a finished future instead of replaying the read into 'No future by that id'", async () => {
		await withFutureServer(
			[RESULT_SERIALIZATION_FAILURE, UNKNOWN_FUTURE,],
			async (client, requests,) => {
				const error = await client.futures.wait("F", { timeoutMs: 5_000, },).catch((caught: unknown,) =>
					caught,
				);
				expect(error,).toBeInstanceOf(DataikuError,);
				expect(error,).toMatchObject({
					status: 500,
					message: expect.stringContaining("heatmapParams",),
					definiteFailure: true,
					retryable: false,
					category: "validation",
					retryHint: expect.stringContaining("discarded the future",),
				},);
				expect(requests,).toEqual(["GET /public/api/futures/F?peek=false",],);
			},
		);
	});

	it("still retries a consuming read that failed before reaching DSS", async () => {
		await withFutureServer([
			{ status: 502, body: "Bad Gateway", },
			{ status: 200, body: { hasResult: true, alive: false, result: { count: 3, }, }, },
		], async (client, requests,) => {
			await expect(client.futures.wait("F", { timeoutMs: 10_000, },),).resolves.toMatchObject({
				state: "DONE",
				success: true,
				result: { count: 3, },
			},);
			expect(requests,).toHaveLength(2,);
		},);
	});

	it("explains an unknown or already retrieved future id for get and peek", async () => {
		await withFutureServer([UNKNOWN_FUTURE,], async (client, requests,) => {
			for (const read of [() => client.futures.get("F",), () => client.futures.peek("F",),]) {
				const error = await read().catch((caught: unknown,) => caught,);
				expect(error,).toMatchObject({
					status: 400,
					retryable: false,
					retryHint: expect.stringContaining("already retrieved",),
				},);
			}
			expect(requests,).toEqual([
				"GET /public/api/futures/F?peek=false",
				"GET /public/api/futures/F?peek=true",
			],);
		},);
	});
});
