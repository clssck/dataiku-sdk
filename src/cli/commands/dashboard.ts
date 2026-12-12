import { ClientValidationError, } from "../../errors.js";
import { deepMerge, } from "../../utils/deep-merge.js";
import { jsonInput, num, parseBooleanOption, rejectEmptyFlagValues, } from "../coerce.js";
import { executionMode, } from "../flags.js";
import { readIfExists, skipResult, } from "../output.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, UsageError, } from "../usage.js";

const TABLE_DASHBOARD = {
	name: "Orders dashboard",
	listed: true,
	pages: [{
		id: "page1",
		grid: {
			tiles: [{
				tileType: "INSIGHT",
				insightId: "INSIGHT_ID",
				insightType: "dataset_table",
				box: { left: 0, top: 0, width: 6, height: 6, },
			},],
		},
	},],
};

export const dashboardCommands: Record<string, CommandMeta> = withUsage("dashboard", {
	list: {
		handler: (c, _a, f,) => c.dashboards.list(f["project-key"] as string | undefined,),
		description: "List project dashboards.",
		examples: ["dss dashboard list",],
	},
	get: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dashboard", "get",),);
			return c.dashboards.get(a[0], f["project-key"] as string | undefined,);
		},
		description:
			"Get dashboard definition. Check pages[].grid.tiles for the saved insight reference and box; this does not verify UI rendering.",
		examples: ["dss dashboard get DASHBOARD_ID --project-key ANALYTICS --fields id,pages",],
	},
	export: {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				1,
				commandUsage("dashboard", "export",),
			);
			const outputPath = f["output"];
			if (typeof outputPath !== "string" || !outputPath.trim()) {
				throw new UsageError("--output PATH is required.", "missing_required_flag",);
			}

			const paperSizeFlag = f["paper-size"];
			if (paperSizeFlag !== undefined && typeof paperSizeFlag !== "string") {
				throw new UsageError("--paper-size requires a value.",);
			}
			const paperSize = (paperSizeFlag ?? "A4").trim();
			if (!paperSize) throw new UsageError("--paper-size must not be empty.",);

			const orientationFlag = f["orientation"];
			if (orientationFlag !== undefined && typeof orientationFlag !== "string") {
				throw new UsageError("--orientation requires a value.",);
			}
			const orientation = (orientationFlag ?? "LANDSCAPE").trim().toUpperCase();
			if (orientation !== "PORTRAIT" && orientation !== "LANDSCAPE") {
				throw new UsageError("--orientation must be PORTRAIT or LANDSCAPE.", "invalid_enum",);
			}

			const fileTypeFlag = f["file-type"];
			if (fileTypeFlag !== undefined && typeof fileTypeFlag !== "string") {
				throw new UsageError("--file-type requires a value.",);
			}
			const fileType = (fileTypeFlag ?? "PDF").trim().toUpperCase();
			if (fileType !== "PDF") {
				throw new UsageError("--file-type must be PDF.", "invalid_enum",);
			}

			const slideIndexFlag = f["slide-index"];
			if (
				slideIndexFlag !== undefined
				&& (typeof slideIndexFlag !== "string" || !/^(0|[1-9]\d*)$/u.test(slideIndexFlag,))
			) {
				throw new UsageError("--slide-index must be a non-negative integer.",);
			}
			const slideIndex = num(slideIndexFlag, "--slide-index",) ?? 0;

			const response = await c.dashboards.export(a[0], {
				paperSize,
				orientation,
				fileType,
				slideIndex,
				projectKey: f["project-key"] as string | undefined,
			},);
			const bytes = Buffer.from(await c.readBoundedBytes(response,),);
			const isPdf = bytes.length >= 5
				&& bytes[0] === 0x25
				&& bytes[1] === 0x50
				&& bytes[2] === 0x44
				&& bytes[3] === 0x46
				&& bytes[4] === 0x2d;
			if (!isPdf) {
				throw new ClientValidationError(
					"DSS dashboard export did not return a PDF.",
					"validation_failed",
					"Confirm DSS graphics export is configured and retry the export.",
				);
			}
			await Bun.write(outputPath, bytes,);
			return {
				path: outputPath,
				bytes: bytes.length,
				contentType: response.headers.get("content-type",) ?? undefined,
				dashboardId: a[0],
				paperSize,
				orientation,
				fileType,
				slideIndex,
			};
		},
		description: "Render a dashboard page as PDF. Requires DSS graphics export to be configured.",
		examples: [
			"dss dashboard export DASHBOARD_ID --output dashboard.pdf",
			"dss dashboard export DASHBOARD_ID --output dashboard.pdf --orientation LANDSCAPE --slide-index 0",
		],
	},
	create: {
		handler: async (c, _a, f,) => {
			const settings = jsonInput(f,);
			const flagName = f["name"] as string | undefined;
			const settingsName = settings?.["name"];
			const name = flagName ?? (typeof settingsName === "string" ? settingsName : undefined);
			const listed = parseBooleanOption(f["listed"], "--listed",);
			if (!name) {
				throw new UsageError(
					`--name or dashboard settings containing a string name are required. Usage: ${
						commandUsage("dashboard", "create",)
					}`,
				);
			}
			const payload: Record<string, unknown> = { ...(settings ?? { pages: [], }), name, };
			if (listed !== undefined) payload.listed = listed;
			const pk = f["project-key"] as string | undefined;
			if (f["if-not-exists"] === true || executionMode(f,).dryRun) {
				const existing = (await c.dashboards.list(pk,)).find((dashboard,) => dashboard.name === name,);
				if (existing && f["if-not-exists"] === true && !executionMode(f,).dryRun) {
					return skipResult("dashboard", existing.id, "exists", { current: existing, },);
				}
				if (executionMode(f,).dryRun) {
					return {
						dryRun: true,
						action: "create",
						resource: "dashboard",
						name,
						payload,
						...(existing ? { current: existing, } : {}),
					};
				}
			}
			const created = await c.dashboards.create({
				name,
				listed,
				settings,
				projectKey: pk,
			},);
			return { created: created.id, resource: "dashboard", ...created, };
		},
		description:
			"Create a dashboard from settings or a name (empty pages). For a live tile, use insight create's returned created ID as insightId and insight get's type as insightType, in the same project. Preview with --plan before applying.",
		examplePayload: TABLE_DASHBOARD,
		examples: [
			`dss dashboard create --project-key ANALYTICS --data '${JSON.stringify(TABLE_DASHBOARD,)}'`,
			"dss dashboard create --name 'Agent dashboard' --listed true --dry-run",
		],
	},
	update: {
		validate: (_a, f,) => rejectEmptyFlagValues(f, ["name",],),
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				1,
				commandUsage("dashboard", "update",),
			);
			const name = f["name"] as string | undefined;
			const listed = parseBooleanOption(f["listed"], "--listed",);
			const data = jsonInput(f,);
			if (name === undefined && listed === undefined && !data) {
				throw new UsageError("--name, --listed, --data, --data-file, or --stdin is required.",);
			}
			if (executionMode(f,).dryRun) {
				const current = await c.dashboards.get(a[0], f["project-key"] as string | undefined,);
				const next = deepMerge(current, data ?? {},);
				if (name !== undefined) next.name = name;
				if (listed !== undefined) next.listed = listed;
				return { dryRun: true, action: "update", resource: "dashboard", id: a[0], current, next, };
			}
			return c.dashboards.update(a[0], {
				name,
				listed,
				data,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Update dashboard settings via merge.",
		examples: ["dss dashboard update DASHBOARD_ID --listed true --dry-run",],
	},
	delete: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("dashboard", "delete",),);
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun || f["if-exists"] === true) {
				const current = await readIfExists(() => c.dashboards.get(a[0], pk,),);
				if (!current) return skipResult("dashboard", a[0], "missing",);
				if (executionMode(f,).dryRun) {
					return { dryRun: true, action: "delete", resource: "dashboard", id: a[0], current, };
				}
			}
			await c.dashboards.delete(a[0], pk,);
			return { deleted: a[0], resource: "dashboard", };
		},
		description: "Delete a dashboard.",
		examples: ["dss dashboard delete DASHBOARD_ID --dry-run",],
	},
},);
