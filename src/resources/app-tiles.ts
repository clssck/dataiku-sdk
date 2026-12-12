import { ClientValidationError, } from "../errors.js";
import { isRecord, } from "../utils/records.js";
import { SHA256_HEX_PATTERN, } from "../utils/stable-hash.js";

export type AppTileOperation = "add" | "update" | "move" | "remove";

export interface AppTileAddInput {
	/** Zero-based section; the section count appends a new section. */
	section: number;
	/** Zero-based insertion index; defaults to the end of the section. */
	index?: number;
	tile: Record<string, unknown> & { type: string; };
}

export interface AppTileRemoveInput {
	section: number;
	index: number;
}

export interface AppTileUpdateInput extends AppTileRemoveInput {
	/** Replace supplied top-level fields, not nested values. The type cannot change. */
	patch: Record<string, unknown>;
}

export interface AppTileMoveInput extends AppTileRemoveInput {
	toSection: number;
	/** The final index after the tile has moved. */
	toIndex: number;
}

export type AppTileEdit =
	| { operation: "add"; input: AppTileAddInput; }
	| { operation: "update"; input: AppTileUpdateInput; }
	| { operation: "move"; input: AppTileMoveInput; }
	| { operation: "remove"; input: AppTileRemoveInput; };

export interface AppTileWriteOptions {
	/** Full manifest hash from getManifestVersion; the PUT is still unconditional. */
	expectHash: string;
	/** Read and validate against live DSS without sending a PUT. */
	dryRun?: boolean;
}

export interface AppTileLocation extends AppTileRemoveInput {
	toSection?: number;
	toIndex?: number;
}

export interface AppTileEditSummary {
	operation: AppTileOperation;
	location: AppTileLocation;
	/** Present for add only; true when the edit appends a new section. */
	sectionCreated?: boolean;
	tileType: string | null;
}

const BODY_FIELDS: Record<AppTileOperation, readonly string[]> = {
	add: ["section", "index", "tile",],
	update: ["section", "index", "patch",],
	move: ["section", "index", "toSection", "toIndex",],
	remove: ["section", "index",],
};

const WORKFLOW_ID_FIELDS = {
	SCENARIO_RUN: ["scenarioId",],
	DOWNLOAD_MANAGED_FOLDER_FILE: ["folderId", "itemPath",],
} as const;

function invalid(operation: AppTileOperation, message: string, field?: string,): never {
	throw new ClientValidationError(message, "validation_failed", undefined, {
		operation,
		...(field === undefined ? {} : { field, }),
	},);
}

function isNonBlank(value: unknown,): value is string {
	return typeof value === "string" && value.trim().length > 0;
}

/** Reject cycles and values such as undefined, sparse arrays, or non-finite numbers. */
function isJson(value: unknown, ancestors = new Set<object>(),): boolean {
	if (value === null || typeof value === "string" || typeof value === "boolean") return true;
	if (typeof value === "number") return Number.isFinite(value,);
	if (typeof value !== "object" || ancestors.has(value,)) return false;
	const prototype: unknown = Object.getPrototypeOf(value,);
	ancestors.add(value,);
	if (Array.isArray(value,)) {
		if (prototype !== Array.prototype || Object.keys(value,).length !== value.length) return false;
		for (let i = 0; i < value.length; i++) {
			if (!Object.hasOwn(value, i,) || !isJson(value[i], ancestors,)) return false;
		}
	} else {
		if (prototype !== Object.prototype && prototype !== null) return false;
		if (!Object.values(value,).every(item => isJson(item, ancestors,),)) return false;
	}
	ancestors.delete(value,);
	return true;
}

/** Validates workflow field shapes offline; guarded save verifies existence on DSS. */
function assertWorkflowShape(
	operation: AppTileOperation,
	tile: Record<string, unknown>,
	partial = false,
): void {
	const type = tile["type"];
	if (type === "SCENARIO_RUN" || type === "DOWNLOAD_MANAGED_FOLDER_FILE") {
		for (const key of WORKFLOW_ID_FIELDS[type]) {
			if ((!partial || Object.hasOwn(tile, key,)) && !isNonBlank(tile[key],)) {
				invalid(operation, `A ${type} tile requires a non-empty ${key}.`, key,);
			}
		}
	}
	const params = tile["params"];
	if (
		type === "PROJECT_VARIABLES_EDIT" && (!partial || Object.hasOwn(tile, "params",))
		&& (!Array.isArray(params,) || params.length === 0
			|| !params.every(param => isRecord(param,) && isNonBlank(param["name"],),))
	) {
		invalid(
			operation,
			"PROJECT_VARIABLES_EDIT params must be a non-empty array of objects with non-empty variable names.",
			"params",
		);
	}
}

/** Shared offline validation for SDK edits and CLI plans. */
export function parseAppTileEdit(operation: AppTileOperation, body: unknown,): AppTileEdit {
	if (!isRecord(body,) || !isJson(body,)) {
		invalid(operation, "The app tile edit body must be a JSON object.",);
	}
	const unknown = Object.keys(body,).filter(key => !BODY_FIELDS[operation].includes(key,),);
	if (unknown.length) invalid(operation, `Unknown app tile edit field(s): ${unknown.join(", ",)}.`,);
	const position = (field: string,): number => {
		const value = body[field];
		if (typeof value !== "number" || !Number.isSafeInteger(value,) || value < 0) {
			invalid(operation, `App tile ${field} must be a non-negative safe integer.`, field,);
		}
		return value;
	};
	const section = position("section",);
	if (operation === "add") {
		const tile = body["tile"];
		if (!isRecord(tile,) || !isNonBlank(tile["type"],) || tile["type"].trim() !== tile["type"]) {
			invalid(
				operation,
				"The added tile must be an object with a non-empty type without surrounding whitespace.",
				"tile",
			);
		}
		assertWorkflowShape(operation, tile,);
		return {
			operation,
			input: {
				section,
				...(body["index"] === undefined ? {} : { index: position("index",), }),
				tile: tile as AppTileAddInput["tile"],
			},
		};
	}
	const index = position("index",);
	if (operation === "update") {
		const patch = body["patch"];
		if (!isRecord(patch,) || Object.keys(patch,).length === 0) {
			invalid(operation, "The app tile update patch must be a non-empty JSON object.", "patch",);
		}
		if (Object.hasOwn(patch, "__proto__",)) {
			invalid(operation, "A tile patch cannot set __proto__.", "patch",);
		}
		if (
			Object.hasOwn(patch, "type",)
			&& (!isNonBlank(patch["type"],) || patch["type"].trim() !== patch["type"])
		) {
			invalid(
				operation,
				"A patched type must be a non-empty string without surrounding whitespace.",
				"patch",
			);
		}
		assertWorkflowShape(operation, patch, true,);
		return { operation, input: { section, index, patch, }, };
	}
	if (operation === "move") {
		return {
			operation,
			input: { section, index, toSection: position("toSection",), toIndex: position("toIndex",), },
		};
	}
	return { operation, input: { section, index, }, };
}

export function parseAppTileExpectHash(value: unknown,): string {
	if (typeof value !== "string" || value.length !== 64 || !SHA256_HEX_PATTERN.test(value,)) {
		throw new ClientValidationError(
			"App tile edits require an expected manifest hash (a 64-character SHA-256 hex digest).",
			"validation_failed",
			"Use the manifestHash returned by `dss app manifest-version` for the manifest your section and tile indices come from.",
		);
	}
	return value.toLowerCase();
}

/** Copy only changed arrays and records; unknown content outside the edit is opaque. */
export function applyAppTileEdit(
	manifest: Record<string, unknown>,
	edit: AppTileEdit,
): { manifest: Record<string, unknown>; summary: AppTileEditSummary; } {
	const { operation, input, } = edit;
	const { section, } = input;
	const raw = manifest["homepageSections"];
	if (raw !== undefined && !Array.isArray(raw,)) {
		invalid(
			operation,
			"The live app manifest's homepageSections is not an array.",
			"homepageSections",
		);
	}
	const sections: unknown[] = raw ?? [];
	const checkRange = (field: string, value: number, max: number,): void => {
		if (value <= max) return;
		throw new ClientValidationError(
			`App tile ${field} ${value} is out of range (${
				max < 0 ? "no positions available" : `0..${max}`
			}).`,
			"validation_failed",
			"Read the current positions with `dss app instance-manifest`.",
			{ operation, field, value, max: max < 0 ? null : max, },
		);
	};
	const readSection = (at: number,) => {
		const current = sections[at];
		if (!isRecord(current,)) {
			invalid(operation, `Homepage section ${at} is not an object.`, "section",);
		}
		const tiles = current["tiles"];
		if (tiles !== undefined && !Array.isArray(tiles,)) {
			invalid(operation, `Homepage section ${at} does not have a tiles array.`, "tiles",);
		}
		return { current, tiles: (tiles ?? []) as unknown[], };
	};
	const finish = (
		next: unknown[],
		location: AppTileLocation,
		tile: unknown,
		sectionCreated?: boolean,
	) => ({
		manifest: next === sections ? manifest : { ...manifest, homepageSections: next, },
		summary: {
			operation,
			location,
			...(sectionCreated === undefined ? {} : { sectionCreated, }),
			tileType: isRecord(tile,) && typeof tile["type"] === "string" ? tile["type"] : null,
		},
	});
	checkRange("section", section, operation === "add" ? sections.length : sections.length - 1,);
	if (operation === "add" && section === sections.length) {
		checkRange("index", input.index ?? 0, 0,);
		return finish(
			[...sections, { tiles: [input.tile,], },],
			{ section, index: 0, },
			input.tile,
			true,
		);
	}
	const source = readSection(section,);
	const index = input.index ?? source.tiles.length;
	checkRange("index", index, source.tiles.length - (operation === "add" ? 0 : 1),);
	const tile = source.tiles[index];
	const location = { section, index, };
	if (operation === "move" && section === input.toSection && index === input.toIndex) {
		return finish(sections, { ...location, toSection: section, toIndex: index, }, tile,);
	}
	const next = [...sections,];
	const tiles = [...source.tiles,];
	next[section] = { ...source.current, tiles, };
	switch (operation) {
		case "add":
			tiles.splice(index, 0, input.tile,);
			return finish(next, location, input.tile, false,);
		case "update": {
			if (!isRecord(tile,)) {
				invalid(operation, `Tile ${index} in section ${section} is not an object.`, "patch",);
			}
			const { patch, } = input;
			if (Object.hasOwn(patch, "type",) && patch["type"] !== tile["type"]) {
				invalid(
					operation,
					"A tile patch cannot change its type. Remove the tile and add a replacement instead.",
					"type",
				);
			}
			const updated = { ...tile, ...patch, };
			assertWorkflowShape(operation, updated,);
			tiles[index] = updated;
			return finish(next, location, updated,);
		}
		case "move": {
			const { toSection, toIndex, } = input;
			checkRange("toSection", toSection, sections.length - 1,);
			tiles.splice(index, 1,);
			if (toSection === section) {
				checkRange("toIndex", toIndex, tiles.length,);
				tiles.splice(toIndex, 0, tile,);
			} else {
				const dest = readSection(toSection,);
				checkRange("toIndex", toIndex, dest.tiles.length,);
				const destTiles = [...dest.tiles,];
				destTiles.splice(toIndex, 0, tile,);
				next[toSection] = { ...dest.current, tiles: destTiles, };
			}
			return finish(next, { ...location, toSection, toIndex, }, tile,);
		}
		case "remove":
			tiles.splice(index, 1,);
			return finish(next, location, tile,);
	}
}
