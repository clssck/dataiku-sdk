import { expect, it, } from "bun:test";
import { mkdtemp, rm, } from "node:fs/promises";
import { tmpdir, } from "node:os";
import { join, } from "node:path";
import { sendJson, withCliServer, } from "./cli/_harness.js";
import { initializeLiveManifest, LiveCommandError, LiveRunContext, } from "./live-context.js";
import { exerciseDss15Surface, } from "./live-dss15-surface.js";

/** A plan must not need credentials or load project environment files. */
class NoEnvPlanContext extends LiveRunContext {
	override childEnv(): NodeJS.ProcessEnv {
		return { DATAIKU_DISABLE_ENV: "1", };
	}
}

async function offlineCase(
	url: string,
	profile: string,
	id: string,
	body: (ctx: LiveRunContext,) => Promise<void>,
): Promise<void> {
	const dir = await mkdtemp(join(tmpdir(), "dss-live-surface-",),);
	try {
		const file = join(dir, "manifest.json",);
		const credentials = { url, apiKey: "fake-loopback-key", };
		const manifest = await initializeLiveManifest(
			file,
			credentials,
			"test-owner",
			"test-connection",
			[
				"core",
				profile,
			],
		);
		const ctx = new NoEnvPlanContext(file, manifest, credentials, "run", [id,],);
		await body(ctx,);
	} finally {
		await rm(dir, { recursive: true, },);
	}
}

it("runs privileged previews offline and reports blocked, without live successes", async () => {
	const requests: string[] = [];
	await withCliServer((req, res,) => {
		requests.push(`${req.method} ${req.url}`,);
		sendJson(res, { message: "The privileged preview must not contact DSS", }, 500,);
	}, async url => {
		await offlineCase(url, "infrastructure", "infrastructure.admin.write-plans", async ctx => {
			await exerciseDss15Surface(ctx,);
			expect(requests,).toEqual([],);
			expect(ctx.manifest.cases,).toMatchObject([{
				id: "infrastructure.admin.write-plans",
				status: "blocked",
				required: false,
				executedActions: [],
				error: expect.stringContaining("Not executed",),
			},],);
			expect(ctx.manifest.commands.map(command => [command.action, command.mode, command.exitCode,],),)
				.toEqual([
					["admin.save-general-settings", "plan", 0,],
					["admin.save-variables", "plan", 0,],
					["admin.set-license", "plan", 0,],
					["admin.add-audit-event", "plan", 0,],
					["global-tag.create", "plan", 0,],
					["global-tag.update", "plan", 0,],
					["global-tag.create-tag", "plan", 0,],
					["global-tag.update-tag", "plan", 0,],
					["global-tag.delete-tag", "plan", 0,],
					["global-tag.delete", "plan", 0,],
				],);
		},);
	},);
}, 30_000,);

it("withholds the response of a failed admin log read from live results", async () => {
	const raw = "platform log data must not be copied to the report";
	await offlineCase(
		"http://127.0.0.1:1",
		"infrastructure",
		"infrastructure.admin.log-tail",
		async ctx => {
			ctx.run = async <T,>(argv: string[],): Promise<T> => {
				if (argv[0] === "admin" && argv[1] === "list-logs") return [{ name: "backend.log", },] as T;
				if (argv[0] === "admin" && argv[1] === "get-log") {
					throw new LiveCommandError(raw, 2, { status: 500, error: raw, },);
				}
				throw new Error(`Unexpected command ${argv.join(" ",)}`,);
			};
			await exerciseDss15Surface(ctx,);
			expect(ctx.manifest.cases,).toMatchObject([{
				status: "failed",
				error: expect.stringContaining("HTTP 500",),
			},],);
			expect(JSON.stringify(ctx.manifest,),).not.toContain(raw,);
		},
	);
});

it("reconciles an unacknowledged comparison create by its exact marker without replaying it", async () => {
	await offlineCase("http://127.0.0.1:1", "ml", "ml.model-comparison.lifecycle", async ctx => {
		ctx.manifest.fixtures.ml = { savedModelId: "saved", savedModelVersionId: "version", };
		const comparisons = [{ id: "do-not-touch", displayName: `live_cmp_${ctx.runId}_previous`, },];
		const writes: string[] = [];
		ctx.run = async <T,>(argv: string[],): Promise<T> => {
			const [resource, action, id,] = argv;
			if (resource !== "model-comparison") throw new Error(`Unexpected resource ${resource}`,);
			if (action === "list") return comparisons as T;
			if (action === "create" && argv.includes("--dry-run",)) {
				return { plannedAndDryRun: true, method: "POST", } as T;
			}
			if (action === "create") {
				const name = argv[argv.indexOf("--name",) + 1];
				writes.push("POST",);
				comparisons.push({ id: "created", displayName: name, },);
				throw new LiveCommandError("create response lost", 2, { code: "ambiguous_outcome", },);
			}
			if (action === "delete") {
				writes.push(`DELETE ${id}`,);
				const index = comparisons.findIndex(item => item.id === id,);
				if (index < 0) throw new Error(`Unowned comparison deletion ${id}`,);
				comparisons.splice(index, 1,);
				return { deleted: id, } as T;
			}
			throw new Error(`Unexpected comparison action ${action}`,);
		};
		await exerciseDss15Surface(ctx,);
		expect(writes,).toEqual(["POST", "DELETE created",],);
		expect(comparisons.map(item => item.id,),).toEqual(["do-not-touch",],);
		expect(ctx.manifest.cases,).toMatchObject([{
			status: "failed",
			error: expect.stringContaining("create response lost",),
		},],);
	},);
});
