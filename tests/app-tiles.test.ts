import { describe, expect, it, } from "bun:test";
import { mkdtempSync, rmSync, } from "node:fs";
import { tmpdir, } from "node:os";
import { join, } from "node:path";
import { DataikuClient, } from "../src/client.js";
import type { AppTileWriteOptions, } from "../src/resources/app-tiles.js";
import { stableHash, } from "../src/utils/stable-hash.js";
import { dss, dssFailure, dssWithInput, } from "./cli/_harness.js";

const ROOT = "/public/api/projects/TEST";
const MANIFEST_PATH = `${ROOT}/app-manifest`;
const GET = `GET ${MANIFEST_PATH}`;
const PUT = `PUT ${MANIFEST_PATH}`;
const scenario = { type: "SCENARIO_RUN", scenarioId: "REPORT", buttonText: "Run", };
const download = {
	type: "DOWNLOAD_MANAGED_FOLDER_FILE",
	folderId: "OUTPUT",
	itemPath: "/report.json",
};
const form = {
	type: "PROJECT_VARIABLES_EDIT",
	behavior: "MODAL",
	params: [{ name: "threshold", type: "STRING", },],
};
const custom = {
	type: "PLUGIN_TILE",
	config: { scenarioId: "opaque", params: [1,], },
	unknown: { enabled: true, },
};

type Manifest = Record<string, unknown>;
type Section = { title?: string; tiles: Array<Record<string, unknown>>; };
const sectionsOf = (manifest: Manifest,) => manifest["homepageSections"] as Section[];
const seed = (...homepageSections: Section[]) => ({
	projectAppType: "APP_TEMPLATE",
	version: "4.1",
	permissions: { view: ["analysts",], },
	homepageSections,
});

function fakeDss(initial: Manifest,) {
	let current = initial;
	const requests: string[] = [];
	const puts: Manifest[] = [];
	const controls = {
		putStatus: 204,
		readbackStatus: 200,
		afterRead: undefined as ((manifest: Manifest,) => Manifest) | undefined,
		afterPut: undefined as ((manifest: Manifest,) => Manifest) | undefined,
	};
	const server = Bun.serve({
		hostname: "127.0.0.1",
		port: 0,
		async fetch(req,) {
			const request = `${req.method} ${new URL(req.url,).pathname}`;
			requests.push(request,);
			switch (request) {
				case GET: {
					if (puts.length && controls.readbackStatus !== 200) {
						return Response.json({ message: "Readback failed", }, { status: controls.readbackStatus, },);
					}
					const response = Response.json(current,);
					if (controls.afterRead) current = controls.afterRead(current,);
					return response;
				}
				case PUT: {
					const submitted = await req.json() as Manifest;
					puts.push(submitted,);
					if (controls.putStatus !== 204) {
						return Response.json({ message: "Write outcome unknown", }, { status: controls.putStatus, },);
					}
					current = controls.afterPut ? controls.afterPut(submitted,) : submitted;
					return new Response(null, { status: 204, },);
				}
				case `GET ${ROOT}/`:
					return Response.json({ projectAppType: "APP_TEMPLATE", },);
				case `GET ${ROOT}/scenarios/`:
					return Response.json([{ id: "REPORT", name: "Build report", },],);
				case `GET ${ROOT}/managedfolders/`:
					return Response.json([{ id: "OUTPUT", name: "Reports", },],);
				case `GET ${ROOT}/variables/`:
					return Response.json({ standard: {}, local: { threshold: 1, }, },);
				default:
					return Response.json({ message: `Unexpected ${request}`, }, { status: 404, },);
			}
		},
	},);
	const url = server.url.origin;
	const apps = new DataikuClient({ url, apiKey: "fake", projectKey: "TEST", },).applications;
	const flags = ["--url", url, "--api-key", "fake", "--project-key", "TEST",];
	const options = { env: { DATAIKU_DISABLE_ENV: "1", }, };
	return {
		apps,
		requests,
		puts,
		controls,
		cli(args: string[], input?: string,) {
			return input === undefined
				? dss([...args, ...flags,], options,)
				: dssWithInput([...args, ...flags,], input, options,);
		},
		async cliError(args: string[], exitCode = 1,) {
			const failure = await dssFailure([...args, ...flags,], options,);
			expect(failure.code,).toBe(exitCode,);
			return JSON.parse(failure.stdout,);
		},
		get current() {
			return current;
		},
		stop: () => server.stop(true,),
	};
}

const editArgs = (
	action: string,
	input: unknown,
	hash: string,
) => ["app", `tile-${action}`, "--data", JSON.stringify(input,), "--expect-hash", hash,];

describe("SDK native app tile edits", () => {
	it("appends and inserts workflow tiles, preserving the manifest through DSS normalization", async () => {
		const originalSection = {
			title: "Existing title",
			description: "Don't replace",
			tiles: [custom,],
		};
		const baseline = seed(originalSection, { tiles: [], },);
		const f = fakeDss(baseline,);
		try {
			f.controls.afterPut = manifest => ({
				...manifest,
				homepageSections: sectionsOf(manifest,).map(section => {
					const { title: _, ...rest } = section;
					return {
						...rest,
						tiles: section.tiles.map(tile =>
							tile["type"] === "PROJECT_VARIABLES_EDIT"
								? {
									...tile,
									envSelection: { envMode: "INHERIT", },
									params: [{ ...form.params[0], allowDuplicates: true, },],
								}
								: tile,
						),
					};
				},),
			});
			const first = await f.apps.addAppTile(
				{ section: 0, index: 0, tile: scenario, },
				{ expectHash: stableHash(baseline,).toUpperCase(), },
			);
			expect(first,).toMatchObject({
				outcome: "persisted",
				putAttempts: 1,
				sectionCreated: false,
				location: { section: 0, index: 0, },
				beforeHash: stableHash(baseline,),
				afterHash: stableHash(f.current,),
				normalizedFields: ['$["homepageSections"][0]["title"]',],
			},);
			expect(f.puts[0],).toEqual({
				...baseline,
				homepageSections: [{ ...originalSection, tiles: [scenario, custom,], }, { tiles: [], },],
			},);
			const second = await f.apps.addAppTile(
				{ section: 0, tile: download, },
				{ expectHash: first.afterHash!, },
			);
			expect(second.location,).toEqual({ section: 0, index: 2, },);
			const third = await f.apps.addAppTile(
				{ section: 2, tile: form, },
				{ expectHash: second.afterHash!, },
			);
			expect(third,).toMatchObject({
				outcome: "persisted",
				sectionCreated: true,
				location: { section: 2, index: 0, },
				normalizedFields: [
					'$["homepageSections"][2]["tiles"][0]["envSelection"]',
					'$["homepageSections"][2]["tiles"][0]["params"][0]["allowDuplicates"]',
				],
			},);
			expect(f.current,).toEqual({
				...baseline,
				homepageSections: [
					{ description: originalSection.description, tiles: [scenario, custom, download,], },
					{ tiles: [], },
					{
						tiles: [{
							...form,
							envSelection: { envMode: "INHERIT", },
							params: [{ ...form.params[0], allowDuplicates: true, },],
						},],
					},
				],
			},);
			expect(f.requests,).toEqual([
				GET,
				`GET ${ROOT}/scenarios/`,
				PUT,
				GET,
				GET,
				`GET ${ROOT}/scenarios/`,
				`GET ${ROOT}/managedfolders/`,
				PUT,
				GET,
				GET,
				`GET ${ROOT}/scenarios/`,
				`GET ${ROOT}/managedfolders/`,
				`GET ${ROOT}/variables/`,
				PUT,
				GET,
			],);
		} finally {
			await f.stop();
		}
	});

	it("starts a homepage when sections and app type are absent from the manifest", async () => {
		const baseline = { version: "2", };
		const f = fakeDss(baseline,);
		try {
			const result = await f.apps.addAppTile(
				{ section: 0, tile: custom, },
				{ expectHash: stableHash(baseline,), },
			);
			expect(result,).toMatchObject({
				outcome: "persisted",
				projectAppType: "APP_TEMPLATE",
				sectionCreated: true,
			},);
			expect(f.current,).toEqual({ ...baseline, homepageSections: [{ tiles: [custom,], },], },);
			expect(f.requests,).toEqual([GET, `GET ${ROOT}/`, PUT, GET, `GET ${ROOT}/`,],);
		} finally {
			await f.stop();
		}
	});

	it("updates whole fields, preserves unknown tile members and avoids no-op PUTs", async () => {
		const baseline = seed({ tiles: [custom,], },);
		const f = fakeDss(baseline,);
		try {
			const patch = { config: { newValue: null, }, };
			const written = await f.apps.updateAppTile(
				{ section: 0, index: 0, patch, },
				{ expectHash: stableHash(baseline,), },
			);
			expect(written.differences,).toContainEqual({
				path: '$["homepageSections"][0]["tiles"][0]["config"]["scenarioId"]',
				kind: "removed",
				before: "opaque",
			},);
			expect(f.current,).toEqual(seed({ tiles: [{ ...custom, ...patch, },], },),);
			const update = await f.apps.updateAppTile(
				{ section: 0, index: 0, patch, },
				{ expectHash: written.afterHash!, },
			);
			const move = await f.apps.moveAppTile(
				{ section: 0, index: 0, toSection: 0, toIndex: 0, },
				{ expectHash: written.afterHash!, },
			);
			for (const noOp of [update, move,]) {
				expect(noOp,).toMatchObject({
					outcome: "unchanged",
					changed: false,
					putAttempts: 0,
					differences: [],
				},);
				expect(noOp.afterHash,).toBe(written.afterHash,);
			}
			expect(f.requests,).toEqual([GET, PUT, GET, GET, GET,],);
		} finally {
			await f.stop();
		}
	});

	it("uses final indices within and across sections and keeps emptied sections", async () => {
		const a = { type: "STATIC", label: "a", };
		const b = { type: "STATIC", label: "b", };
		const baseline = seed({ tiles: [a, b, custom,], }, { tiles: [], },);
		const f = fakeDss(baseline,);
		try {
			const first = await f.apps.moveAppTile(
				{ section: 0, index: 0, toSection: 0, toIndex: 2, },
				{ expectHash: stableHash(baseline,), },
			);
			expect(sectionsOf(f.current,)[0]?.tiles,).toEqual([b, custom, a,],);
			const second = await f.apps.moveAppTile(
				{ section: 0, index: 1, toSection: 1, toIndex: 0, },
				{ expectHash: first.afterHash!, },
			);
			expect(sectionsOf(f.current,),).toEqual([{ tiles: [b, a,], }, { tiles: [custom,], },],);
			await f.apps.removeAppTile({ section: 1, index: 0, }, { expectHash: second.afterHash!, },);
			expect(f.current,).toEqual(seed({ tiles: [b, a,], }, { tiles: [], },),);
		} finally {
			await f.stop();
		}
	});

	it("rejects malformed inputs before a read and out-of-range or type changes before a PUT", async () => {
		const baseline = seed({ tiles: [custom,], },);
		const f = fakeDss(baseline,);
		const hash = { expectHash: stableHash(baseline,), };
		try {
			await expect(f.apps.removeAppTile({ section: 0, index: 0, }, {} as AppTileWriteOptions,),)
				.rejects.toThrow("expected manifest hash",);
			await expect(f.apps.removeAppTile({ section: -1, index: 0, }, hash,),).rejects.toThrow(
				"non-negative safe integer",
			);
			await expect(f.apps.moveAppTile({ section: 0, index: 0, toSection: 0, toIndex: 0.1, }, hash,),)
				.rejects.toThrow("non-negative safe integer",);
			await expect(f.apps.removeAppTile({ section: 0, index: 0, extra: true, } as never, hash,),)
				.rejects.toThrow("Unknown app tile edit field",);
			await expect(f.apps.updateAppTile({ section: 0, index: 0, patch: {}, }, hash,),).rejects.toThrow(
				"non-empty JSON object",
			);
			await expect(
				f.apps.updateAppTile({
					section: 0,
					index: 0,
					patch: JSON.parse('{"__proto__":{"polluted":true}}',),
				}, hash,),
			).rejects.toThrow("cannot set __proto__",);
			const sparse = Object.assign(Array(1,), { extra: true, },);
			await expect(f.apps.updateAppTile({ section: 0, index: 0, patch: { config: sparse, }, }, hash,),)
				.rejects.toThrow("must be a JSON object",);
			for (const params of [undefined, [], null, [{ name: "", },],]) {
				const tile = { type: "PROJECT_VARIABLES_EDIT", ...(params === undefined ? {} : { params, }), };
				await expect(f.apps.addAppTile({ section: 0, tile, }, hash,),).rejects.toThrow(
					"params must be a non-empty array",
				);
			}
			await expect(
				f.apps.addAppTile(
					{ section: 0, tile: { type: download.type, folderId: download.folderId, }, },
					hash,
				),
			).rejects.toThrow("non-empty itemPath",);
			expect(f.requests,).toEqual([],);

			await expect(f.apps.addAppTile({ section: 1, index: 1, tile: scenario, }, hash,),).rejects
				.toThrow("index 1 is out of range",);
			await expect(f.apps.removeAppTile({ section: 0, index: 1, }, hash,),).rejects.toThrow(
				"index 1 is out of range",
			);
			await expect(f.apps.moveAppTile({ section: 0, index: 0, toSection: 0, toIndex: 1, }, hash,),)
				.rejects.toThrow("toIndex 1 is out of range",);
			await expect(f.apps.moveAppTile({ section: 0, index: 0, toSection: 1, toIndex: 0, }, hash,),)
				.rejects.toThrow("toSection 1 is out of range",);
			await expect(f.apps.updateAppTile({ section: 0, index: 0, patch: { type: "STATIC", }, }, hash,),)
				.rejects.toThrow("cannot change its type",);
			expect(f.requests,).toEqual([GET, GET, GET, GET, GET,],);
		} finally {
			await f.stop();
		}
	});

	it("refuses an older hash before resolving indices against the changed snapshot", async () => {
		const baseline = seed({ tiles: [custom,], },);
		const competing = seed();
		const f = fakeDss(baseline,);
		try {
			f.controls.afterRead = manifest => manifest === baseline ? competing : baseline;
			const { manifestHash, } = await f.apps.getManifestVersion();
			await expect(f.apps.removeAppTile({ section: 0, index: 0, }, { expectHash: manifestHash, },),)
				.rejects.toMatchObject({
					code: "validation_failed",
					details: { expectedHash: manifestHash, actualHash: stableHash(competing,), },
				},);
			expect(f.requests,).toEqual([GET, GET,],);
		} finally {
			await f.stop();
		}
	});

	it("checks references before writes and rejects non-template manifests", async () => {
		const baseline = seed();
		const f = fakeDss(baseline,);
		try {
			await expect(
				f.apps.addAppTile(
					{ section: 0, tile: { ...scenario, scenarioId: "Build report", }, },
					{ expectHash: stableHash(baseline,), dryRun: true, },
				),
			).rejects.toMatchObject({
				code: "validation_failed",
				details: {
					errors: [{
						code: "MISSING_SCENARIO",
						path: '$["homepageSections"][0]["tiles"][0]["scenarioId"]',
					},],
				},
			},);
			expect(f.requests,).toEqual([GET, `GET ${ROOT}/scenarios/`,],);
		} finally {
			await f.stop();
		}
		const instance = { ...baseline, projectAppType: "APP_INSTANCE", };
		const i = fakeDss(instance,);
		try {
			await expect(
				i.apps.addAppTile({ section: 0, tile: scenario, }, { expectHash: stableHash(instance,), },),
			).rejects.toThrow("Only Dataiku App template",);
			expect(i.requests,).toEqual([GET,],);
		} finally {
			await i.stop();
		}
	});

	it("validates malformed reference fields on the effective tile after a patch", async () => {
		const baseline = seed({ tiles: [scenario, download, form,], },);
		const f = fakeDss(baseline,);
		try {
			const expectHash = stableHash(baseline,);
			for (
				const [index, patch, field,] of [
					[0, { scenarioId: null, }, "scenarioId",],
					[1, { itemPath: "", }, "itemPath",],
					[1, { folderId: 7, }, "folderId",],
					[2, { params: [], }, "params",],
				] as const
			) {
				await expect(f.apps.updateAppTile({ section: 0, index, patch, }, { expectHash, },),).rejects
					.toMatchObject({
						code: "validation_failed",
						details: { field, },
					},);
			}
			expect(f.requests,).toEqual([GET, GET, GET, GET,],);
		} finally {
			await f.stop();
		}
	});

	it("does not report success when readback lost unrelated content or cannot be read", async () => {
		const baseline = { ...seed({ tiles: [custom,], },), ["__proto__"]: { opaque: true, }, };
		const f = fakeDss(baseline,);
		try {
			f.controls.afterPut = ({ __proto__: _dropped, ...manifest },) => manifest;
			await expect(
				f.apps.removeAppTile({ section: 0, index: 0, }, { expectHash: stableHash(baseline,), },),
			).rejects.toThrow("did not persist the submitted manifest",);
			expect(Object.hasOwn(f.puts[0], "__proto__",),).toBe(true,);
			expect(f.requests,).toEqual([GET, PUT, GET,],);
		} finally {
			await f.stop();
		}
		const lost = fakeDss(baseline,);
		try {
			lost.controls.readbackStatus = 403;
			const result = await lost.apps.removeAppTile(
				{ section: 0, index: 0, },
				{ expectHash: stableHash(baseline,), },
			);
			expect(result,).toMatchObject({
				outcome: "indeterminate",
				persisted: null,
				afterHash: null,
				putAttempts: 1,
				error: { errorStatus: 403, },
			},);
			expect(lost.requests,).toEqual([GET, PUT, GET,],);
		} finally {
			await lost.stop();
		}
	});
});

describe("CLI native app tile edits", () => {
	it("validates and diffs online without a PUT, then applies all four verbs", async () => {
		const baseline = seed({ tiles: [custom,], }, { tiles: [], },);
		const f = fakeDss(baseline,);
		const dir = mkdtempSync(join(tmpdir(), "dss-tile-",),);
		try {
			const hash = stableHash(baseline,);
			const add = editArgs("add", { section: 0, tile: scenario, }, hash,);
			const preview = JSON.parse((await f.cli([...add, "--dry-run",],)).stdout,);
			expect(preview,).toMatchObject({
				outcome: "dry-run",
				persisted: false,
				beforeHash: hash,
				afterHash: hash,
				putAttempts: 0,
				differences: [{
					kind: "added",
					path: '$["homepageSections"][0]["tiles"][1]',
					after: scenario,
				},],
			},);
			expect(f.requests,).toEqual([GET, `GET ${ROOT}/scenarios/`,],);
			const added = JSON.parse((await f.cli(add,)).stdout,);
			expect(added,).toMatchObject({
				outcome: "persisted",
				desiredHash: preview.desiredHash,
				location: { section: 0, index: 1, },
			},);
			const file = join(dir, "patch.json",);
			await Bun.write(
				file,
				JSON.stringify({ section: 0, index: 1, patch: { buttonText: "Build", }, },),
			);
			const updated = JSON.parse(
				(await f.cli(["app", "tile-update", "--data-file", file, "--expect-hash", added.afterHash,],))
					.stdout,
			);
			expect(updated.differences,).toEqual([{
				kind: "changed",
				path: '$["homepageSections"][0]["tiles"][1]["buttonText"]',
				before: "Run",
				after: "Build",
			},],);
			const moved = JSON.parse(
				(await f.cli(
					["app", "tile-move", "--stdin", "--expect-hash", updated.afterHash,],
					JSON.stringify({ section: 0, index: 1, toSection: 1, toIndex: 0, },),
				)).stdout,
			);
			expect(moved.location,).toEqual({ section: 0, index: 1, toSection: 1, toIndex: 0, },);
			expect(sectionsOf(f.current,)[1]?.tiles,).toEqual([{ ...scenario, buttonText: "Build", },],);
			const removed = JSON.parse(
				(await f.cli(editArgs("remove", { section: 1, index: 0, }, moved.afterHash,),)).stdout,
			);
			expect(removed.afterHash,).toBe(hash,);
			expect(f.puts,).toHaveLength(4,);
			expect(f.current,).toEqual(baseline,);
		} finally {
			rmSync(dir, { recursive: true, force: true, },);
			await f.stop();
		}
	});

	it(
		"plans all four tile commands without contacting DSS",
		async () => {
			const baseline = seed();
			const f = fakeDss(baseline,);
			const hash = stableHash(baseline,);
			try {
				for (
					const [action, input,] of [
						["add", { section: 5, tile: scenario, },],
						["update", { section: 5, index: 12, patch: { buttonText: "Build", }, },],
						["move", { section: 5, index: 12, toSection: 3, toIndex: 1, },],
						["remove", { section: 5, index: 12, },],
					] as const
				) {
					const { stdout, } = await f.cli([...editArgs(action, input, hash.toUpperCase(),), "--plan",],);
					expect(JSON.parse(stdout,),).toMatchObject({
						plan: true,
						exact: false,
						method: "PUT",
						endpoint: MANIFEST_PATH,
						expectHash: hash,
						operation: action,
						payload: input,
						unresolved: [
							"app-template",
							"expected-hash-match",
							"index-bounds",
							"references",
							"full-manifest-diff",
						],
					},);
				}
				expect(f.requests,).toEqual([],);
			} finally {
				await f.stop();
			}
		},
		15_000,
	);

	it(
		"refuses invalid tile inputs in plan and apply before contacting DSS",
		async () => {
			const baseline = seed();
			const f = fakeDss(baseline,);
			const hash = stableHash(baseline,);
			try {
				for (const mode of [[], ["--plan",],]) {
					const invalidIndex = await f.cliError([
						...editArgs("remove", { section: 0, index: "0", }, hash,),
						...mode,
					],);
					expect(invalidIndex,).toMatchObject({
						code: "validation_failed",
						details: { field: "index", },
					},);
					const invalidHash = await f.cliError([
						...editArgs("remove", { section: 0, index: 0, }, "wrong",),
						...mode,
					],);
					expect(invalidHash,).toMatchObject({
						code: "validation_failed",
						error: expect.stringContaining("SHA-256",),
					},);
					const missingHash = await f.cliError([
						"app",
						"tile-remove",
						"--data",
						'{"section":0,"index":0}',
						...mode,
					],);
					expect(missingHash,).toMatchObject({ code: "missing_required_flag", },);
					const invalidWorkflow = await f.cliError([
						...editArgs("add", { section: 0, tile: { type: "PROJECT_VARIABLES_EDIT", }, }, hash,),
						...mode,
					],);
					expect(invalidWorkflow,).toMatchObject({
						code: "validation_failed",
						details: { field: "params", },
					},);
				}
				const conflict = await f.cliError([
					...editArgs("remove", { section: 0, index: 0, }, hash,),
					"--stdin",
					"--plan",
				],);
				expect(conflict,).toMatchObject({ code: "conflicting_input_sources", },);
				expect(f.requests,).toEqual([],);
			} finally {
				await f.stop();
			}
		},
		15_000,
	);

	it("distinguishes stale input and an ambiguous PUT without retrying", async () => {
		const baseline = seed({ tiles: [custom,], },);
		const f = fakeDss(baseline,);
		const input = { section: 0, index: 0, };
		const actualHash = stableHash(baseline,);
		try {
			const stale = "0".repeat(64,);
			expect(await f.cliError(editArgs("remove", input, stale,),),).toMatchObject({
				code: "validation_failed",
				details: { expectedHash: stale, actualHash, },
			},);
			f.controls.putStatus = 503;
			expect(await f.cliError(editArgs("remove", input, actualHash,), 2,),).toMatchObject({
				code: "ambiguous_outcome",
				details: {
					result: { outcome: "indeterminate", persisted: null, afterHash: null, putAttempts: 1, },
				},
			},);
			expect(f.requests,).toEqual([GET, GET, PUT,],);
		} finally {
			await f.stop();
		}
	});
});
