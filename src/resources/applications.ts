import { ClientValidationError, DataikuError, type DataikuErrorCategory, } from "../errors.js";
import { projectIncarnationHash, } from "../utils/project-incarnation.js";
import {
	compareStrings,
	SHA256_HEX_PATTERN,
	stableHash,
	stableJson,
} from "../utils/stable-hash.js";
import {
	applyAppTileEdit,
	type AppTileAddInput,
	type AppTileEditSummary,
	type AppTileMoveInput,
	type AppTileOperation,
	type AppTileRemoveInput,
	type AppTileUpdateInput,
	type AppTileWriteOptions,
	parseAppTileEdit,
	parseAppTileExpectHash,
} from "./app-tiles.js";
import { BaseResource, } from "./base.js";

export interface AppListItem extends Record<string, unknown> {
	appId?: string;
	projectKey?: string;
	name?: string;
}

export interface AppInstanceRef extends Record<string, unknown> {
	appId?: string;
	projectKey?: string;
	jobId?: string;
}

export interface BusinessAppListItem extends Record<string, unknown> {
	id?: string;
	projectKey?: string;
	name?: string;
}

export interface BusinessAppInstanceUserPermissions extends Record<string, unknown> {
	login?: string;
	admin?: boolean;
	readProjectContent?: boolean;
	writeProjectContent?: boolean;
}

export interface DeleteAppInstanceOptions {
	/** Refuse deletion unless the current creationTag hashes to this value. */
	expectedProjectIncarnationHash?: string;
}

// ---------------------------------------------------------------------------
// App manifest validation and comparison
// ---------------------------------------------------------------------------

export type AppManifestReferenceKind = "scenario" | "folder" | "variable";

/**
 * Source-verifiable app-manifest reference locations. Validation is scoped to
 * homepage tiles so identically named keys in arbitrary custom tile `config`
 * objects are never treated as references.
 */
export const APP_MANIFEST_REFERENCE_KEYS: Record<AppManifestReferenceKind, string[]> = {
	scenario: ["SCENARIO_RUN.scenarioId",],
	folder: ["DOWNLOAD_MANAGED_FOLDER_FILE.folderId",],
	variable: ["PROJECT_VARIABLES_EDIT.params[].name",],
};

export interface AppManifestReference {
	kind: AppManifestReferenceKind;
	path: string;
	value: string;
	exists: boolean;
}

export interface AppManifestCheck {
	kind: AppManifestReferenceKind;
	status: "ok" | "failed" | "skipped";
	checked: number;
	malformed: number;
	missing: number;
}

export interface AppManifestIssue {
	code:
		| "INVALID_MANIFEST_ROOT"
		| "INVALID_REFERENCE_VALUE"
		| "MISSING_SCENARIO"
		| "MISSING_FOLDER"
		| "MISSING_VARIABLE";
	path: string;
	message: string;
}

export interface AppManifestValidationResult {
	valid: boolean;
	projectKey: string;
	manifestHash: string;
	references: AppManifestReference[];
	checks: AppManifestCheck[];
	errors: AppManifestIssue[];
}

export interface AppManifestPathDifference {
	path: string;
	kind: "added" | "removed" | "changed";
	template?: unknown;
	instance?: unknown;
}

export interface AppManifestComparisonResult {
	appId: string;
	projectKey: string;
	templateHash: string;
	instanceHash: string;
	identical: boolean;
	omittedFields: string[];
	differences: AppManifestPathDifference[];
}

/**
 * Raw app-manifest version markers. DSS renders the Application header version
 * from the manifest's own `version` string, so that field (with its optional
 * `versionNotes`) is the authoritative state; no separate publish/release
 * transaction exists on the public API.
 */
export interface AppManifestVersionState {
	projectKey: string;
	projectAppType: string | null;
	version: string | null;
	versionNotes: string | null;
	manifestHash: string;
}

/**
 * One consistent app-manifest read: the full document plus the version state
 * and app id derived from that same document, so `manifestHash` always
 * describes `manifest` (a valid `expectHash` for edits made to it).
 */
export interface AppManifestSnapshot extends AppManifestVersionState {
	/** Manifest `id`, the app id `create-instance` takes; null when DSS returned none. */
	appId: string | null;
	manifest: Record<string, unknown>;
}

export interface AppManifestVersionUpdate {
	/** New manifest `version` string. Must be non-empty when supplied. */
	version?: string;
	/** New manifest `versionNotes` string. May be empty to clear existing notes. */
	versionNotes?: string;
	/**
	 * 64-hex manifest hash the caller last read, used as a non-atomic stale-read
	 * guard: the write is refused when the manifest already differs at the
	 * verification read. It cannot prevent a concurrent write that lands between
	 * that read and this write.
	 */
	expectHash?: string;
	/** Compute and report the change without issuing a write. */
	dryRun?: boolean;
}

/**
 * The only concurrency control the public app-manifest endpoint permits. DSS
 * exposes no conditional write (no ETag, no If-Match, no version token), so
 * `expectHash` can only detect a hash that is already stale when it is checked;
 * it can never turn the subsequent PUT into a conditional write. Every
 * manifest-version write
 * result reports this literal so callers can machine-check the guarantee they
 * actually get instead of inferring one from prose.
 */
export const APP_MANIFEST_CONCURRENCY_CONTROL = "client-side-non-atomic-stale-read-check";

export type AppManifestConcurrencyControl = typeof APP_MANIFEST_CONCURRENCY_CONTROL;

export type AppManifestVersionWriteOutcome =
	| "persisted"
	| "dry-run"
	| "unchanged"
	| "indeterminate";

export interface AppManifestVersionWriteFailure {
	/** Sanitized summary; never echoes response bodies or secrets. */
	error: string;
	errorStatus: number | null;
	errorCategory: DataikuErrorCategory | null;
	remediation: string;
}

export interface AppManifestVersionWriteResult {
	projectKey: string;
	projectAppType: string | null;
	/** Fields the caller asked to set; null means "left untouched". */
	requested: { version: string | null; versionNotes: string | null; };
	/** True when the desired manifest differs from the manifest that was read. */
	changed: boolean;
	dryRun: boolean;
	/**
	 * True only after a write was accepted and re-read as exactly `desired`.
	 * False for unchanged/dry-run results. Null when the write outcome could
	 * not be observed (transport loss, transient/server failure, or failed
	 * verification read) — the write may still have landed.
	 */
	persisted: boolean | null;
	outcome: AppManifestVersionWriteOutcome;
	before: AppManifestVersionState;
	desired: AppManifestVersionState;
	/**
	 * Last state observed on the server; equals `before` when nothing was
	 * written. Null when the write outcome could not be observed.
	 */
	after: AppManifestVersionState | null;
	/**
	 * Always `"client-side-non-atomic-stale-read-check"`. The GET→PUT window is
	 * unguarded: this client can overwrite a competing write that lands after its
	 * GET, and that lost update is not detectable when this client's PUT wins.
	 * The final read only verifies the state observed after this client's PUT.
	 */
	concurrencyControl: AppManifestConcurrencyControl;
	/** Present only when outcome is "indeterminate". */
	error?: AppManifestVersionWriteFailure;
}

export interface AppManifestSaveOptions {
	/**
	 * 64-hex `manifestHash` from `getManifestSnapshot` or `getManifestVersion`, used as a non-atomic
	 * stale-read guard; it never makes the PUT conditional.
	 */
	expectHash?: string;
	/** Validate and diff against the live manifest without issuing a write. */
	dryRun?: boolean;
}

export interface AppManifestSaveDifference {
	path: string;
	kind: "added" | "removed" | "changed";
	before?: unknown;
	after?: unknown;
	/** True for a section title DSS drops on save; it never persists. */
	dssDropsOnSave?: true;
}

const SECTION_TITLE_PATH = /^\$\["homepageSections"\]\[\d+\]\["title"\]$/;
const TILE_DEFAULT_PATH =
	/^\$\["homepageSections"\]\[(\d+)\]\["tiles"\]\[(\d+)\](?:\["envSelection"\]|\["params"\]\[(\d+)\]\["allowDuplicates"\])$/;

function sectionTitlePath(index: number,): string {
	return `$["homepageSections"][${index}]["title"]`;
}

/** Paths of every `homepageSections[i].title` the manifest carries. */
function sectionTitlePaths(manifest: Record<string, unknown>,): string[] {
	const sections = manifest["homepageSections"];
	if (!Array.isArray(sections,)) return [];
	const paths: string[] = [];
	sections.forEach((section, index,) => {
		if (isPlainRecord(section,) && Object.hasOwn(section, "title",)) {
			paths.push(sectionTitlePath(index,),);
		}
	},);
	return paths;
}

/**
 * The submitted manifest with `homepageSections[i].title` removed where, and
 * only where, the readback section at the same index is an object lacking
 * `title`. A title that is present but different is left in `expected`, so it
 * still mismatches.
 */
function expectedAfterSectionTitleDrop(
	desired: Record<string, unknown>,
	after: Record<string, unknown>,
): { expected: Record<string, unknown>; normalizedFields: string[]; } {
	const sections = desired["homepageSections"];
	const afterSections = after["homepageSections"];
	if (!Array.isArray(sections,) || !Array.isArray(afterSections,)) {
		return { expected: desired, normalizedFields: [], };
	}
	const normalizedFields: string[] = [];
	const expectedSections = sections.map((section, index,) => {
		const afterSection = afterSections[index];
		if (
			!isPlainRecord(section,) || !Object.hasOwn(section, "title",)
			|| !isPlainRecord(afterSection,) || Object.hasOwn(afterSection, "title",)
		) return section;
		normalizedFields.push(sectionTitlePath(index,),);
		const { title: _dropped, ...rest } = section;
		return rest;
	},);
	return { expected: { ...desired, homepageSections: expectedSections, }, normalizedFields, };
}

/**
 * A live → submitted removal at this path represents DSS restoring a field
 * the submitter omitted. An explicit submitted value produces a different
 * diff (or none at all) and is never treated as a normalization.
 */
function isDssSaveDefault(
	{ path, kind, template, }: AppManifestPathDifference,
	live: Record<string, unknown>,
	submitted: Record<string, unknown>,
): boolean {
	if (kind !== "removed") return false;
	const match = TILE_DEFAULT_PATH.exec(path,);
	if (!match) return false;
	const [, sectionIndex, tileIndex, paramIndex,] = match;
	const getTile = (manifest: Record<string, unknown>,): Record<string, unknown> | undefined => {
		const sections = manifest["homepageSections"];
		const section: unknown = Array.isArray(sections,) ? sections[Number(sectionIndex,)] : undefined;
		const tiles = isPlainRecord(section,) ? section["tiles"] : undefined;
		const tile: unknown = Array.isArray(tiles,) ? tiles[Number(tileIndex,)] : undefined;
		return isPlainRecord(tile,) && tile["type"] === "PROJECT_VARIABLES_EDIT" ? tile : undefined;
	};
	const liveTile = getTile(live,);
	const submittedTile = getTile(submitted,);
	if (!liveTile || !submittedTile) return false;
	if (paramIndex === undefined) {
		return isPlainRecord(template,) && Object.keys(template,).length === 1
			&& template["envMode"] === "INHERIT";
	}
	if (template !== true) return false;
	const isStringParam = (tile: Record<string, unknown>,): boolean => {
		const params = tile["params"];
		const param: unknown = Array.isArray(params,) ? params[Number(paramIndex,)] : undefined;
		return isPlainRecord(param,) && param["type"] === "STRING";
	};
	return isStringParam(liveTile,) && isStringParam(submittedTile,);
}

/** Compact proof of a guarded manifest save, never a copy of the manifest. */
export interface AppManifestSaveVerification {
	/** Manifest `id` (app id) from the post-PUT readback when persisted, else from the live read. */
	appId: string | null;
	/**
	 * True when a server read matched the submitted manifest apart from
	 * `omittedFields` and `normalizedFields`: the post-PUT readback for
	 * "persisted", the live read for "unchanged". False for "dry-run"
	 * (a prediction only); null for "indeterminate".
	 */
	verified: boolean | null;
	/** Per-kind reference checks of the submitted manifest against the template project. */
	checks: AppManifestCheck[];
}

export interface AppManifestSaveResult {
	projectKey: string;
	projectAppType: string | null;
	/** True when the submitted manifest differs from the live one beyond known DSS rewrites and root identity fields. */
	changed: boolean;
	dryRun: boolean;
	/** True only after one PUT and a matching readback, allowing known DSS rewrites; null when unobservable. */
	persisted: boolean | null;
	outcome: AppManifestVersionWriteOutcome;
	/** Hash of the full live manifest before the write (same digest as `manifestHash` of manifest-version). */
	beforeHash: string;
	/** Hash of the submitted manifest. */
	desiredHash: string;
	/** Full readback hash, `beforeHash` if no PUT was made, or null if unobservable. */
	afterHash: string | null;
	/** Root identity fields DSS owns, excluded from the diff and readback comparison. */
	omittedFields: string[];
	/** Live → submitted differences. */
	differences: AppManifestSaveDifference[];
	/**
	 * Exact paths of known DSS rewrites: dropped section titles and default
	 * `envSelection` / `allowDuplicates` added to PROJECT_VARIABLES_EDIT tiles
	 * / STRING params. After a write, these were observed in the readback;
	 * without a write, titles are predicted and defaults are checked against live.
	 * Manifest hashes are never normalized.
	 */
	normalizedFields: string[];
	/** Number of PUTs issued: 0 or 1. The PUT is never replayed. */
	putAttempts: 0 | 1;
	concurrencyControl: AppManifestConcurrencyControl;
	/** Present only when outcome is "indeterminate". */
	error?: AppManifestVersionWriteFailure;
	/** Persisted-state evidence: app id, readback verdict, reference checks. */
	verification: AppManifestSaveVerification;
}

/** Result of a positional homepage tile edit through the guarded manifest save. */
export type AppTileWriteResult = AppManifestSaveResult & AppTileEditSummary;

const APP_MANIFEST_SAVE_INDETERMINATE_REMEDIATION =
	"Whether DSS persisted the manifest could not be verified. Use `dss app manifest-snapshot` to compare the live hash to desiredHash and inspect known DSS rewrites. The save is never replayed automatically; do not retry an unresolved write.";

/** Thrown-error carrier so the void SDK entry point can rethrow the original cause. */
interface AppManifestSaveOutcome {
	result: AppManifestSaveResult;
	cause?: unknown;
}

/**
 * Root-level project identity fields excluded from template-vs-instance
 * comparison. `projectAppType` differs by construction (APP_TEMPLATE vs
 * APP_INSTANCE), and `projectKey` names the distinct template/instance
 * projects. Every other field, including version markers and unknown fields,
 * remains governed and is compared.
 */
const APP_MANIFEST_COMPARE_OMITTED_FIELDS = [
	"projectKey",
	"projectAppType",
] as const;

function isPlainRecord(value: unknown,): value is Record<string, unknown> {
	return value !== null && typeof value === "object" && !Array.isArray(value,);
}

function propertyPath(path: string, key: string,): string {
	return `${path}[${JSON.stringify(key,)}]`;
}

/**
 * Extract a reference value using the manifest key's singular/plural shape:
 * singular `*Id`/`*Name` keys hold one non-empty string and plural
 * `*Ids`/`*Names` keys hold an array of non-empty strings. Anything else is
 * reported as malformed. Purely functional: never mutates the manifest.
 */
function collectReferenceValue(
	value: unknown,
	path: string,
	key: string,
	kind: AppManifestReferenceKind,
	references: AppManifestReference[],
	issues: Array<{ kind: AppManifestReferenceKind; issue: AppManifestIssue; }>,
): void {
	const plural = key.endsWith("Ids",) || key.endsWith("Names",);
	const expected = plural ? "an array of non-empty strings" : "a non-empty string";
	const malformed = (issuePath = path,): void => {
		issues.push({
			kind,
			issue: {
				code: "INVALID_REFERENCE_VALUE",
				path: issuePath,
				message: `Reference key "${key}" must hold ${expected}.`,
			},
		},);
	};
	if (!plural) {
		if (typeof value === "string" && value.length > 0) {
			references.push({ kind, path, value, exists: false, },);
		} else {
			malformed();
		}
		return;
	}
	if (!Array.isArray(value,)) {
		malformed();
		return;
	}
	for (let i = 0; i < value.length; i++) {
		const item = value[i];
		const itemPath = `${path}[${i}]`;
		if (typeof item === "string" && item.length > 0) {
			references.push({ kind, path: itemPath, value: item, exists: false, },);
		} else {
			malformed(itemPath,);
		}
	}
}

function omitRootFields(value: unknown, omitted: readonly string[],): unknown {
	if (!isPlainRecord(value,)) return value;
	const result = Object.create(null,) as Record<string, unknown>;
	for (const key of Object.keys(value,)) {
		if (omitted.includes(key,)) continue;
		result[key] = value[key];
	}
	return result;
}

/**
 * Project a manifest onto its version state. Only string values count: a
 * non-string `version` is reported as null rather than coerced, so callers can
 * never mistake `3` or `null` for a released version string, and no `N/A`
 * placeholder is invented. The hash covers the whole manifest so the
 * stale-read check detects edits to any field, not just the version markers.
 */
function manifestVersionState(
	projectKey: string,
	projectAppType: string | null,
	manifest: Record<string, unknown>,
): AppManifestVersionState {
	return {
		projectKey,
		projectAppType,
		version: typeof manifest["version"] === "string" ? manifest["version"] : null,
		versionNotes: typeof manifest["versionNotes"] === "string" ? manifest["versionNotes"] : null,
		manifestHash: stableHash(manifest,),
	};
}

function manifestAppId(manifest: Record<string, unknown>,): string | null {
	return typeof manifest["id"] === "string" ? manifest["id"] : null;
}

function diffValues(
	template: unknown,
	instance: unknown,
	path: string,
): AppManifestPathDifference[] {
	if (isPlainRecord(template,) && isPlainRecord(instance,)) {
		const keys = Array.from(
			new Set([...Object.keys(template,), ...Object.keys(instance,),],),
		).sort(compareStrings,);
		const differences: AppManifestPathDifference[] = [];
		for (const key of keys) {
			const childPath = propertyPath(path, key,);
			const inTemplate = Object.prototype.hasOwnProperty.call(template, key,);
			const inInstance = Object.prototype.hasOwnProperty.call(instance, key,);
			if (inTemplate && !inInstance) {
				differences.push({ path: childPath, kind: "removed", template: template[key], },);
			} else if (!inTemplate && inInstance) {
				differences.push({ path: childPath, kind: "added", instance: instance[key], },);
			} else {
				differences.push(...diffValues(template[key], instance[key], childPath,),);
			}
		}
		return differences;
	}
	if (Array.isArray(template,) && Array.isArray(instance,)) {
		const differences: AppManifestPathDifference[] = [];
		const length = Math.max(template.length, instance.length,);
		for (let i = 0; i < length; i++) {
			const childPath = `${path}[${i}]`;
			if (i >= template.length) {
				differences.push({ path: childPath, kind: "added", instance: instance[i], },);
			} else if (i >= instance.length) {
				differences.push({ path: childPath, kind: "removed", template: template[i], },);
			} else {
				differences.push(...diffValues(template[i], instance[i], childPath,),);
			}
		}
		return differences;
	}
	if (stableJson(template,) === stableJson(instance,)) return [];
	return [{ path, kind: "changed", template, instance, },];
}

const APP_MANIFEST_WRITE_INDETERMINATE_REMEDIATION =
	"Whether DSS persisted the manifest version could not be verified. Re-read the manifest version and compare its hash to the desired hash before retrying; a safe retry writes the identical manifest again.";

/** Never echoes response bodies or secrets, only the DataikuError taxonomy. */
function manifestVersionWriteErrorSummary(
	error: unknown,
	remediation = APP_MANIFEST_WRITE_INDETERMINATE_REMEDIATION,
): AppManifestVersionWriteFailure {
	if (error instanceof DataikuError) {
		return {
			error: error.safeMessage,
			errorStatus: error.status,
			errorCategory: error.category,
			remediation,
		};
	}
	return {
		error: error instanceof Error ? error.message : String(error,),
		errorStatus: null,
		errorCategory: null,
		remediation,
	};
}

/** Definitive 4xx rejections keep their classification; anything else leaves the write unobservable. */
function isDefinitiveWriteRejection(error: unknown,): boolean {
	return error instanceof DataikuError
		&& !error.retryable
		&& error.category !== "unknown"
		&& error.status >= 400
		&& error.status < 500;
}

function indeterminateManifestVersionWriteResult(
	pk: string,
	before: AppManifestVersionState,
	desired: AppManifestVersionState,
	requested: { version: string | null; versionNotes: string | null; },
	error: unknown,
): AppManifestVersionWriteResult {
	return {
		projectKey: pk,
		projectAppType: before.projectAppType,
		requested,
		changed: true,
		dryRun: false,
		persisted: null,
		outcome: "indeterminate",
		before,
		desired,
		after: null,
		concurrencyControl: APP_MANIFEST_CONCURRENCY_CONTROL,
		error: manifestVersionWriteErrorSummary(error,),
	};
}
export class ApplicationsResource extends BaseResource {
	/** List all Dataiku Apps. */
	async listApps(): Promise<AppListItem[]> {
		return this.client.get<AppListItem[]>("/public/api/apps/",);
	}

	/** Get the manifest for a Dataiku App template. */
	async getAppManifest(appId: string,): Promise<Record<string, unknown>> {
		return this.client.get<Record<string, unknown>>(
			`/public/api/apps/${encodeURIComponent(appId,)}/`,
		);
	}

	/** List instances created from a Dataiku App template. */
	async listInstances(appId: string,): Promise<AppInstanceRef[]> {
		return this.client.get<AppInstanceRef[]>(
			`/public/api/apps/${encodeURIComponent(appId,)}/instances/`,
		);
	}

	/** Create an instance from a Dataiku App template. */
	async createInstance(appId: string, body: Record<string, unknown>,): Promise<AppInstanceRef> {
		return this.client.post<AppInstanceRef>(
			`/public/api/apps/${encodeURIComponent(appId,)}/instances`,
			body,
		);
	}

	/** Get the manifest for an app instance project. */
	async getInstanceManifest(projectKey?: string,): Promise<Record<string, unknown>> {
		return this.client.get<Record<string, unknown>>(
			`/public/api/projects/${this.enc(projectKey,)}/app-manifest`,
		);
	}

	private async getProjectDetails(projectKey: string,): Promise<Record<string, unknown>> {
		return this.client.get<Record<string, unknown>>(
			`/public/api/projects/${encodeURIComponent(projectKey,)}/`,
		);
	}

	private async getProjectAppType(projectKey: string,): Promise<string | undefined> {
		const details = await this.getProjectDetails(projectKey,);
		return typeof details.projectAppType === "string" ? details.projectAppType : undefined;
	}

	/**
	 * Shared app-manifest write guard: DSS only accepts manifest saves for app
	 * template projects, so every mutation path rejects instances and ordinary
	 * projects before issuing a PUT.
	 */
	private requireAppTemplateForManifestSave(
		projectKey: string,
		projectAppType: string | null | undefined,
	): void {
		if (projectAppType === "APP_TEMPLATE") return;
		throw new ClientValidationError(
			"Only Dataiku App template project manifests can be saved through the app-manifest endpoint.",
			"validation_failed",
			projectAppType === "APP_INSTANCE"
				? "Save against the Dataiku App template project instead; existing classic app-instance manifests are read-only through this endpoint."
				: "Convert the project to a Dataiku App template before saving its manifest.",
			{ projectAppType: projectAppType ?? null, projectKey, },
		);
	}

	/**
	 * Save the full manifest of a Dataiku App template project (rejects classic
	 * app-instance projects). Runs the same guarded path as
	 * `saveTemplateManifest` and resolves only after the readback matches;
	 * an unobservable outcome rethrows the original error.
	 */
	async saveInstanceManifest(
		manifest: Record<string, unknown>,
		projectKey?: string,
	): Promise<void> {
		const { result, cause, } = await this.saveManifestGuarded({ manifest, }, {}, projectKey,);
		if (result.outcome === "indeterminate") throw cause;
	}

	/**
	 * Guarded full-manifest save for a Dataiku App template.
	 *
	 * Order: validate input → read the live manifest → require APP_TEMPLATE →
	 * optional non-atomic `expectHash` stale check → validate supported homepage
	 * references → diff. Dry runs and unchanged manifests stop there with no
	 * write. Otherwise exactly one unconditional PUT is issued (never replayed),
	 * followed by a readback that must match the submitted manifest, allowing
	 * known DSS rewrites and omitting root identity fields. Transport loss,
	 * transient/server failures, or a failed readback yield outcome
	 * "indeterminate"; a readback that otherwise differs throws.
	 */
	async saveTemplateManifest(
		manifest: Record<string, unknown>,
		options: AppManifestSaveOptions = {},
		projectKey?: string,
	): Promise<AppManifestSaveResult> {
		return (await this.saveManifestGuarded({ manifest, }, options, projectKey,)).result;
	}

	/** Insert a tile into an app template's homepage, optionally appending a section. */
	async addAppTile(
		input: AppTileAddInput,
		options: AppTileWriteOptions,
		projectKey?: string,
	): Promise<AppTileWriteResult> {
		return this.editAppTile("add", input, options, projectKey,);
	}

	/** Replace the supplied top-level fields on one tile without replacing the tile. */
	async updateAppTile(
		input: AppTileUpdateInput,
		options: AppTileWriteOptions,
		projectKey?: string,
	): Promise<AppTileWriteResult> {
		return this.editAppTile("update", input, options, projectKey,);
	}

	/** Move one tile to its final position within or across existing sections. */
	async moveAppTile(
		input: AppTileMoveInput,
		options: AppTileWriteOptions,
		projectKey?: string,
	): Promise<AppTileWriteResult> {
		return this.editAppTile("move", input, options, projectKey,);
	}

	/** Remove one homepage tile, keeping its section. */
	async removeAppTile(
		input: AppTileRemoveInput,
		options: AppTileWriteOptions,
		projectKey?: string,
	): Promise<AppTileWriteResult> {
		return this.editAppTile("remove", input, options, projectKey,);
	}

	private async editAppTile(
		operation: AppTileOperation,
		input: unknown,
		options: AppTileWriteOptions,
		projectKey?: string,
	): Promise<AppTileWriteResult> {
		const edit = parseAppTileEdit(operation, input,);
		const expectHash = parseAppTileExpectHash(options?.expectHash,);
		let summary!: AppTileEditSummary;
		const { result, } = await this.saveManifestGuarded(
			{
				derive: live => {
					// Derive the edit from the very same read whose hash was checked.
					const applied = applyAppTileEdit(live, edit,);
					summary = applied.summary;
					return applied.manifest;
				},
			},
			{ expectHash, dryRun: options.dryRun, },
			projectKey,
		);
		return { ...result, ...summary, };
	}

	private async saveManifestGuarded(
		source:
			| { manifest: Record<string, unknown>; }
			| { derive: (live: Record<string, unknown>,) => Record<string, unknown>; },
		options: AppManifestSaveOptions,
		projectKey?: string,
	): Promise<AppManifestSaveOutcome> {
		const pk = this.resolveProjectKey(projectKey,);
		if ("manifest" in source && !isPlainRecord(source.manifest,)) {
			throw new ClientValidationError(
				"App manifest must be a JSON object.",
				"validation_failed",
				"Supply the full manifest object (`manifest` from `dss app manifest-snapshot`).",
				{ projectKey: pk, },
			);
		}
		const expectHash = options.expectHash;
		if (
			expectHash !== undefined
			&& (typeof expectHash !== "string" || !SHA256_HEX_PATTERN.test(expectHash,))
		) {
			throw new ClientValidationError(
				"Expected manifest hash must be a 64-character SHA-256 hex digest.",
				"validation_failed",
				"Use the manifestHash value returned by manifest-snapshot or manifest-version.",
				{ projectKey: pk, },
			);
		}
		if (options.dryRun !== undefined && typeof options.dryRun !== "boolean") {
			throw new ClientValidationError(
				"Dry-run flag must be a boolean.",
				"validation_failed",
				undefined,
				{ projectKey: pk, },
			);
		}
		const dryRun = options.dryRun === true;

		const { manifest: live, state: before, } = await this.readManifestVersion(pk,);
		this.requireAppTemplateForManifestSave(pk, before.projectAppType,);
		if (expectHash !== undefined && expectHash.toLowerCase() !== before.manifestHash) {
			throw new ClientValidationError(
				`The app manifest for project ${pk} changed since it was read.`,
				"validation_failed",
				"Take a fresh manifest-snapshot and reapply the edit to that document; do not refresh only the hash.",
				{
					projectKey: pk,
					expectedHash: expectHash.toLowerCase(),
					actualHash: before.manifestHash,
				},
			);
		}
		const manifest = "manifest" in source ? source.manifest : source.derive(live,);
		const validation = await this.validateAppManifest(manifest, pk,);
		if (!validation.valid) {
			throw new ClientValidationError(
				`The app manifest for project ${pk} has invalid or missing references.`,
				"validation_failed",
				"Fix the listed references (scenarios, managed folders, project variables) before saving.",
				{ projectKey: pk, errors: validation.errors, checks: validation.checks, },
			);
		}

		const omitted = APP_MANIFEST_COMPARE_OMITTED_FIELDS;
		// Both inputs are plain records (validated above / read from DSS).
		const desiredComparable = omitRootFields(manifest, omitted,) as Record<string, unknown>;
		const liveComparable = omitRootFields(live, omitted,) as Record<string, unknown>;
		const liveDefaults: string[] = [];
		let changed = false;
		const differences: AppManifestSaveDifference[] = diffValues(
			liveComparable,
			desiredComparable,
			"$",
		)
			.map((difference,) => {
				const { path, kind, template, instance, } = difference;
				const dssDropsOnSave = kind === "added" && SECTION_TITLE_PATH.test(path,);
				if (isDssSaveDefault(difference, liveComparable, desiredComparable,)) liveDefaults.push(path,);
				else if (!dssDropsOnSave) changed = true;
				return {
					path,
					kind,
					...(kind === "added" ? {} : { before: template, }),
					...(kind === "removed" ? {} : { after: instance, }),
					...(dssDropsOnSave ? { dssDropsOnSave: true, } : {}),
				};
			},);
		const base: Omit<
			AppManifestSaveResult,
			"persisted" | "outcome" | "afterHash" | "putAttempts" | "normalizedFields" | "verification"
		> = {
			projectKey: pk,
			projectAppType: before.projectAppType,
			changed,
			dryRun,
			beforeHash: before.manifestHash,
			desiredHash: validation.manifestHash,
			omittedFields: [...omitted,],
			differences,
			concurrencyControl: APP_MANIFEST_CONCURRENCY_CONTROL,
		};
		if (!changed || dryRun) {
			return {
				result: {
					...base,
					persisted: false,
					normalizedFields: [...sectionTitlePaths(desiredComparable,), ...liveDefaults,],
					outcome: dryRun ? "dry-run" : "unchanged",
					afterHash: before.manifestHash,
					putAttempts: 0,
					verification: { appId: manifestAppId(live,), verified: !dryRun, checks: validation.checks, },
				},
			};
		}

		const indeterminate = (cause: unknown,): AppManifestSaveOutcome => ({
			result: {
				...base,
				persisted: null,
				normalizedFields: [],
				outcome: "indeterminate",
				afterHash: null,
				putAttempts: 1,
				error: manifestVersionWriteErrorSummary(cause, APP_MANIFEST_SAVE_INDETERMINATE_REMEDIATION,),
				verification: { appId: manifestAppId(live,), verified: null, checks: validation.checks, },
			},
			cause,
		});
		try {
			await this.client.putVoidOnce(
				`/public/api/projects/${encodeURIComponent(pk,)}/app-manifest`,
				manifest,
			);
		} catch (error) {
			if (isDefinitiveWriteRejection(error,)) throw error;
			return indeterminate(error,);
		}
		let after: { manifest: Record<string, unknown>; state: AppManifestVersionState; };
		try {
			after = await this.readManifestVersion(pk,);
		} catch (error) {
			return indeterminate(error,);
		}
		// DSS drops `homepageSections[].title` and adds known PROJECT_VARIABLES_EDIT
		// defaults on save. Only those exact rewrites are tolerated, where the
		// readback shows them; any other missing, added or changed content
		// (a different title, a non-default envSelection, anything else) still
		// fails the comparison.
		const afterComparable = omitRootFields(after.manifest, omitted,) as Record<string, unknown>;
		const titleDrop = expectedAfterSectionTitleDrop(desiredComparable, afterComparable,);
		const normalizedFields = titleDrop.normalizedFields;
		const unexpected = stableJson(afterComparable,) !== stableJson(titleDrop.expected,)
			&& diffValues(afterComparable, titleDrop.expected, "$",).some((difference,) => {
				if (!isDssSaveDefault(difference, afterComparable, titleDrop.expected,)) return true;
				normalizedFields.push(difference.path,);
				return false;
			},);
		if (unexpected) {
			throw new ClientValidationError(
				`Saving the app manifest for project ${pk} did not persist the submitted manifest.`,
				"validation_failed",
				"DSS rejected, rewrote, or concurrently replaced the manifest; take a fresh manifest-snapshot and inspect it before editing again.",
				{
					projectKey: pk,
					beforeHash: before.manifestHash,
					desiredHash: base.desiredHash,
					afterHash: after.state.manifestHash,
					putAttempts: 1,
				},
			);
		}
		return {
			result: {
				...base,
				projectAppType: after.state.projectAppType,
				persisted: true,
				outcome: "persisted",
				afterHash: after.state.manifestHash,
				putAttempts: 1,
				normalizedFields,
				verification: {
					appId: manifestAppId(after.manifest,),
					verified: true,
					checks: validation.checks,
				},
			},
		};
	}

	/**
	 * Read the manifest plus its derived version state. The project type comes
	 * from the manifest when DSS includes it and from project details otherwise,
	 * so ordinary reads cost a single request.
	 */
	private async readManifestVersion(
		projectKey?: string,
	): Promise<{ manifest: Record<string, unknown>; state: AppManifestVersionState; }> {
		const pk = this.resolveProjectKey(projectKey,);
		const manifest = await this.getInstanceManifest(pk,);
		if (!isPlainRecord(manifest,)) {
			throw new ClientValidationError(
				`The app-manifest endpoint for project ${pk} did not return a JSON object.`,
				"validation_failed",
				"Confirm the project is a Dataiku App template or app instance and that no proxy rewrote the response.",
				{ projectKey: pk, },
			);
		}
		const projectAppType = typeof manifest["projectAppType"] === "string"
			? manifest["projectAppType"]
			: (await this.getProjectAppType(pk,)) ?? null;
		return { manifest, state: manifestVersionState(pk, projectAppType, manifest,), };
	}

	/**
	 * Read the authoritative app-manifest version markers. Allowed for app
	 * templates and app instances alike: instance verification compares an
	 * instance's inherited `version` against its template.
	 */
	async getManifestVersion(projectKey?: string,): Promise<AppManifestVersionState> {
		const { state, } = await this.readManifestVersion(projectKey,);
		return state;
	}

	/** Read a full app manifest and the matching hash, version state, and app id. */
	async getManifestSnapshot(projectKey?: string,): Promise<AppManifestSnapshot> {
		const { manifest, state, } = await this.readManifestVersion(projectKey,);
		return { ...state, appId: manifestAppId(manifest,), manifest, };
	}

	/**
	 * Set the manifest `version`/`versionNotes` strings on an app template.
	 *
	 * This is a manifest save, not a publish transaction: DSS exposes no release
	 * endpoint, and new instances simply inherit whatever version string the
	 * template carries at creation time.
	 *
	 * The write is not atomic, and `expectHash` cannot change that: the
	 * endpoint takes every PUT unconditionally, so `expectHash` only rejects a
	 * caller whose hash is already stale at the verification read. This client
	 * can overwrite a writer that commits after that read but before this PUT,
	 * and a final state equal to this client's desired manifest cannot reveal
	 * that lost update. The final read still prevents a different state observed
	 * after the PUT from being reported as persisted.
	 */
	async setManifestVersion(
		update: AppManifestVersionUpdate,
		projectKey?: string,
	): Promise<AppManifestVersionWriteResult> {
		const pk = this.resolveProjectKey(projectKey,);
		if (!isPlainRecord(update,)) {
			throw new ClientValidationError(
				"App manifest version update must be an object.",
				"validation_failed",
				"Supply { version } and/or { versionNotes }.",
				{ projectKey: pk, },
			);
		}
		const requestedVersion = update.version;
		const requestedNotes = update.versionNotes;
		if (requestedVersion === undefined && requestedNotes === undefined) {
			throw new ClientValidationError(
				"No app-manifest version field was supplied.",
				"validation_failed",
				"Supply a version string, version notes, or both.",
				{ projectKey: pk, },
			);
		}
		if (
			requestedVersion !== undefined
			&& (typeof requestedVersion !== "string" || requestedVersion.trim() === "")
		) {
			throw new ClientValidationError(
				"App manifest version must be a non-empty string.",
				"validation_failed",
				"Pass the version string DSS should display in the Application header, for example 1.2.0.",
				{ projectKey: pk, },
			);
		}
		if (requestedNotes !== undefined && typeof requestedNotes !== "string") {
			throw new ClientValidationError(
				"App manifest version notes must be a string.",
				"validation_failed",
				"Pass release notes as text, or an empty string to clear them.",
				{ projectKey: pk, },
			);
		}
		const expectHash = update.expectHash;
		if (
			expectHash !== undefined
			&& (typeof expectHash !== "string" || !SHA256_HEX_PATTERN.test(expectHash,))
		) {
			throw new ClientValidationError(
				"Expected manifest hash must be a 64-character SHA-256 hex digest.",
				"validation_failed",
				"Use the manifestHash value returned by the manifest-version read.",
				{ projectKey: pk, },
			);
		}
		if (update.dryRun !== undefined && typeof update.dryRun !== "boolean") {
			throw new ClientValidationError(
				"Dry-run flag must be a boolean.",
				"validation_failed",
				undefined,
				{ projectKey: pk, },
			);
		}
		const dryRun = update.dryRun === true;

		const { manifest, state: before, } = await this.readManifestVersion(pk,);
		this.requireAppTemplateForManifestSave(pk, before.projectAppType,);
		if (expectHash !== undefined && expectHash.toLowerCase() !== before.manifestHash) {
			throw new ClientValidationError(
				`The app manifest for project ${pk} changed since it was read.`,
				"validation_failed",
				"Re-read the manifest version and retry with the current manifestHash value.",
				{
					projectKey: pk,
					expectedHash: expectHash.toLowerCase(),
					actualHash: before.manifestHash,
				},
			);
		}

		const desiredManifest: Record<string, unknown> = { ...manifest, };
		if (requestedVersion !== undefined) desiredManifest["version"] = requestedVersion;
		if (requestedNotes !== undefined) desiredManifest["versionNotes"] = requestedNotes;
		const desired = manifestVersionState(pk, before.projectAppType, desiredManifest,);
		const requested = {
			version: requestedVersion ?? null,
			versionNotes: requestedNotes ?? null,
		};
		const changed = desired.manifestHash !== before.manifestHash;
		if (!changed || dryRun) {
			return {
				projectKey: pk,
				projectAppType: before.projectAppType,
				requested,
				changed,
				dryRun,
				persisted: false,
				outcome: dryRun ? "dry-run" : "unchanged",
				before,
				desired,
				after: before,
				concurrencyControl: APP_MANIFEST_CONCURRENCY_CONTROL,
			};
		}

		try {
			await this.client.putVoid(
				`/public/api/projects/${encodeURIComponent(pk,)}/app-manifest`,
				desiredManifest,
			);
		} catch (error) {
			// Definitive server rejections keep their normal DataikuError
			// classification; everything else means the write outcome cannot
			// be observed and is reported as indeterminate, never as success.
			if (isDefinitiveWriteRejection(error,)) throw error;
			return indeterminateManifestVersionWriteResult(pk, before, desired, requested, error,);
		}
		let afterManifest: Record<string, unknown>;
		let after: AppManifestVersionState;
		try {
			const verification = await this.readManifestVersion(pk,);
			afterManifest = verification.manifest;
			after = verification.state;
		} catch (error) {
			return indeterminateManifestVersionWriteResult(pk, before, desired, requested, error,);
		}
		if (stableJson(afterManifest,) !== stableJson(desiredManifest,)) {
			throw new ClientValidationError(
				`Saving the app-manifest version for project ${pk} did not persist the requested manifest.`,
				"validation_failed",
				"DSS rejected or rewrote the submitted manifest; re-read the manifest version before claiming any version change.",
				{ projectKey: pk, before, desired, after, },
			);
		}
		return {
			projectKey: pk,
			projectAppType: after.projectAppType,
			requested,
			changed: true,
			dryRun: false,
			persisted: true,
			outcome: "persisted",
			before,
			desired,
			after,
			concurrencyControl: APP_MANIFEST_CONCURRENCY_CONTROL,
		};
	}

	/**
	 * Validate source-verifiable references in app homepage tiles:
	 * SCENARIO_RUN scenario IDs, DOWNLOAD_MANAGED_FOLDER_FILE managed-folder IDs,
	 * and PROJECT_VARIABLES_EDIT parameter names (which DSS maps to project
	 * variables). Tile types outside that set, including custom tiles and their
	 * `config` objects, remain opaque and are never parsed for references. The
	 * manifest is never mutated. Missing/malformed references are returned
	 * deterministically; a reference kind with no applicable tiles does not
	 * trigger its project API.
	 */
	async validateAppManifest(
		manifest: unknown,
		projectKey?: string,
	): Promise<AppManifestValidationResult> {
		const pk = this.resolveProjectKey(projectKey,);
		const references: AppManifestReference[] = [];
		const referenceIssues: Array<{ kind: AppManifestReferenceKind; issue: AppManifestIssue; }> = [];
		const rootIssues: AppManifestIssue[] = [];

		if (!isPlainRecord(manifest,)) {
			rootIssues.push({
				code: "INVALID_MANIFEST_ROOT",
				path: "$",
				message: "App manifest root must be a JSON object.",
			},);
		} else {
			const sections = manifest["homepageSections"];
			if (Array.isArray(sections,)) {
				for (let sectionIndex = 0; sectionIndex < sections.length; sectionIndex += 1) {
					const section = sections[sectionIndex];
					if (!isPlainRecord(section,) || !Array.isArray(section["tiles"],)) continue;
					const tiles = section["tiles"];
					for (let tileIndex = 0; tileIndex < tiles.length; tileIndex += 1) {
						const tile = tiles[tileIndex];
						if (!isPlainRecord(tile,)) continue;
						const tilePath = `$["homepageSections"][${sectionIndex}]["tiles"][${tileIndex}]`;
						if (tile["type"] === "SCENARIO_RUN") {
							collectReferenceValue(
								tile["scenarioId"],
								propertyPath(tilePath, "scenarioId",),
								"scenarioId",
								"scenario",
								references,
								referenceIssues,
							);
						}
						if (tile["type"] === "DOWNLOAD_MANAGED_FOLDER_FILE") {
							collectReferenceValue(
								tile["folderId"],
								propertyPath(tilePath, "folderId",),
								"folderId",
								"folder",
								references,
								referenceIssues,
							);
						}
						if (tile["type"] === "PROJECT_VARIABLES_EDIT") {
							const params = tile["params"];
							if (!Array.isArray(params,)) continue;
							for (let paramIndex = 0; paramIndex < params.length; paramIndex += 1) {
								const param = params[paramIndex];
								if (!isPlainRecord(param,)) continue;
								collectReferenceValue(
									param["name"],
									`${propertyPath(tilePath, "params",)}[${paramIndex}]["name"]`,
									"name",
									"variable",
									references,
									referenceIssues,
								);
							}
						}
					}
				}
			}
		}

		const scenarioIds = new Set<string>();
		const folderIds = new Set<string>();
		const variableNames = new Set<string>();
		if (references.some((r,) => r.kind === "scenario",)) {
			const scenarios = await this.client.scenarios.list(pk,);
			for (const scenario of scenarios) scenarioIds.add(scenario.id,);
		}
		if (references.some((r,) => r.kind === "folder",)) {
			const folders = await this.client.folders.list(pk,);
			for (const folder of folders) folderIds.add(folder.id,);
		}
		if (references.some((r,) => r.kind === "variable",)) {
			const variables = await this.client.variables.get(pk,);
			for (const name of Object.keys({ ...variables.standard, ...variables.local, },)) {
				variableNames.add(name,);
			}
		}

		const missingCodeByKind: Record<AppManifestReferenceKind, AppManifestIssue["code"]> = {
			scenario: "MISSING_SCENARIO",
			folder: "MISSING_FOLDER",
			variable: "MISSING_VARIABLE",
		};
		for (const ref of references) {
			const exists = ref.kind === "scenario"
				? scenarioIds.has(ref.value,)
				: ref.kind === "folder"
				? folderIds.has(ref.value,)
				: variableNames.has(ref.value,);
			ref.exists = exists;
			if (!exists) {
				referenceIssues.push({
					kind: ref.kind,
					issue: {
						code: missingCodeByKind[ref.kind],
						path: ref.path,
						message: `${ref.kind} reference "${ref.value}" does not exist in project ${pk}.`,
					},
				},);
			}
		}

		const kindOrder: Record<AppManifestReferenceKind, number> = {
			scenario: 0,
			folder: 1,
			variable: 2,
		};
		references.sort((a, b,) => (
			a.kind === b.kind ? compareStrings(a.path, b.path,) : kindOrder[a.kind] - kindOrder[b.kind]
		),);
		const errors = [...rootIssues, ...referenceIssues.map((e,) => e.issue,),].sort((a, b,) =>
			compareStrings(a.path, b.path,) || compareStrings(a.code, b.code,),
		);

		const checks: AppManifestCheck[] = [];
		if (rootIssues.length > 0) {
			for (const kind of Object.keys(APP_MANIFEST_REFERENCE_KEYS,) as AppManifestReferenceKind[]) {
				checks.push({ kind, status: "skipped", checked: 0, malformed: 0, missing: 0, },);
			}
		} else {
			for (const kind of Object.keys(APP_MANIFEST_REFERENCE_KEYS,) as AppManifestReferenceKind[]) {
				const kindReferences = references.filter((r,) => r.kind === kind,);
				const malformed =
					referenceIssues.filter((e,) => e.kind === kind && e.issue.code === "INVALID_REFERENCE_VALUE",)
						.length;
				const missing = kindReferences.filter((r,) => !r.exists,).length;
				checks.push({
					kind,
					status: kindReferences.length === 0 && malformed === 0
						? "skipped"
						: malformed + missing > 0
						? "failed"
						: "ok",
					checked: kindReferences.length,
					malformed,
					missing,
				},);
			}
		}

		return {
			valid: errors.length === 0,
			projectKey: pk,
			manifestHash: stableHash(manifest,),
			references,
			checks,
			errors,
		};
	}

	/**
	 * Compare a Dataiku App template manifest with the app-instance manifest of
	 * the target project. Root-level project identity fields in
	 * APP_MANIFEST_COMPARE_OMITTED_FIELDS are omitted from both sides; every
	 * other field — including ones the SDK does not model — is compared.
	 * Hashes cover the omitted-field-normalized states; differences are emitted
	 * as deterministic, path-ordered entries.
	 */
	async compareAppManifest(
		appId: string,
		projectKey?: string,
	): Promise<AppManifestComparisonResult> {
		const pk = this.resolveProjectKey(projectKey,);
		const [templateManifest, instanceManifest,] = await Promise.all([
			this.getAppManifest(appId,),
			this.getInstanceManifest(pk,),
		],);
		const omitted = [...APP_MANIFEST_COMPARE_OMITTED_FIELDS,];
		const template = omitRootFields(templateManifest, omitted,);
		const instance = omitRootFields(instanceManifest, omitted,);
		const differences = diffValues(template, instance, "$",);
		return {
			appId,
			projectKey: pk,
			templateHash: stableHash(template,),
			instanceHash: stableHash(instance,),
			identical: differences.length === 0,
			omittedFields: omitted,
			differences,
		};
	}

	/** Delete an app instance project. */
	async deleteInstance(
		projectKey?: string,
		options: DeleteAppInstanceOptions = {},
	): Promise<void> {
		const expectedIncarnation = options.expectedProjectIncarnationHash;
		if (expectedIncarnation !== undefined && !/^[0-9a-f]{64}$/.test(expectedIncarnation,)) {
			throw new ClientValidationError(
				"expectedProjectIncarnationHash must be a 64-character lowercase SHA-256 hash.",
				"validation_failed",
			);
		}
		let manifest: Record<string, unknown> | undefined;
		try {
			manifest = await this.getInstanceManifest(projectKey,);
		} catch (error) {
			// DSS answers the app-manifest probe with 400 "neither an app template nor an app
			// instance" for ordinary projects; treat only that as "not an app instance". Rethrow
			// everything else (404 not-found, transient, permission) so real failures are not masked.
			if (error instanceof DataikuError && error.status === 400) {
				manifest = undefined;
			} else {
				throw error;
			}
		}
		const pk = this.resolveProjectKey(projectKey,);
		let projectDetails: Record<string, unknown> | undefined;
		const projectAppType = typeof manifest?.projectAppType === "string"
			? manifest.projectAppType
			: manifest
			? (projectDetails = await this.getProjectDetails(pk,)).projectAppType
			: undefined;
		if (projectAppType !== "APP_INSTANCE") {
			throw new ClientValidationError(
				"Only classic Dataiku App instance projects can be deleted through app delete-instance.",
				"validation_failed",
				"Use `dss app delete-instance` only for APP_INSTANCE projects; use `dss project delete` for templates or ordinary projects.",
				{
					projectAppType: typeof projectAppType === "string" ? projectAppType : null,
					projectKey: pk,
				},
			);
		}
		if (expectedIncarnation !== undefined) {
			const details = projectDetails ?? await this.getProjectDetails(pk,);
			const currentIncarnation = projectIncarnationHash(pk, details,);
			if (currentIncarnation !== expectedIncarnation) {
				throw new ClientValidationError(
					`Project ${pk} is not the project incarnation authorized for deletion.`,
					"validation_failed",
					"Refusing deletion after project-key reuse. Inspect the current project and do not delete it as cleanup for the replaced project.",
					{
						projectKey: pk,
						expectedProjectIncarnationHash: expectedIncarnation,
						currentProjectIncarnationHash: currentIncarnation ?? null,
					},
				);
			}
		}
		await this.client.del(`/public/api/projects/${encodeURIComponent(pk,)}`,);
	}

	/** List all Business Apps. */
	async listBusinessApps(): Promise<BusinessAppListItem[]> {
		return this.client.get<BusinessAppListItem[]>("/public/api/business-apps/",);
	}

	/** Get Business App details. */
	async getBusinessApp(id: string,): Promise<Record<string, unknown>> {
		return this.client.get<Record<string, unknown>>(
			`/public/api/business-apps/${encodeURIComponent(id,)}`,
		);
	}

	/** Get Business App settings. */
	async getBusinessAppSettings(id: string,): Promise<Record<string, unknown>> {
		return this.client.get<Record<string, unknown>>(
			`/public/api/business-apps/${encodeURIComponent(id,)}/settings`,
		);
	}

	/** Save Business App settings. */
	async saveBusinessAppSettings(id: string, body: Record<string, unknown>,): Promise<void> {
		await this.client.putVoid(
			`/public/api/business-apps/${encodeURIComponent(id,)}/settings`,
			body,
		);
	}

	/** List instances of a Business App. */
	async listBusinessAppInstances(id: string,): Promise<AppInstanceRef[]> {
		return this.client.get<AppInstanceRef[]>(
			`/public/api/business-apps/${encodeURIComponent(id,)}/instances`,
		);
	}

	/** Create an instance of a Business App. */
	async createBusinessAppInstance(
		id: string,
		body: Record<string, unknown>,
	): Promise<AppInstanceRef> {
		return this.client.post<AppInstanceRef>(
			`/public/api/business-apps/${encodeURIComponent(id,)}/instances`,
			body,
		);
	}

	/** Upgrade a Business App instance to the latest version. */
	async upgradeBusinessAppInstance(id: string, projectKey: string,): Promise<AppInstanceRef> {
		return this.client.post<AppInstanceRef>(
			`/public/api/business-apps/${encodeURIComponent(id,)}/instances/${
				encodeURIComponent(projectKey,)
			}/upgrade`,
			{},
		);
	}

	/** Get a user's effective permissions on a Business App instance. */
	async getBusinessAppInstanceUserPermissions(
		id: string,
		projectKey: string,
		user: string,
	): Promise<BusinessAppInstanceUserPermissions> {
		return this.client.get<BusinessAppInstanceUserPermissions>(
			`/public/api/business-apps/${encodeURIComponent(id,)}/instances/${
				encodeURIComponent(projectKey,)
			}/permissions/${encodeURIComponent(user,)}`,
		);
	}

	/** Install or upgrade a Business App from an archive. */
	async installBusinessAppFromArchive(filePath: string,): Promise<void> {
		await this.client.upload("/public/api/business-apps/install-from-archive", filePath,);
	}
}
