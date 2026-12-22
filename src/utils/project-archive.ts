import StreamZip from "node-stream-zip";
import { stat, } from "node:fs/promises";
import { ClientValidationError, unexpectedResponseError, } from "../errors.js";
import { asRecord, } from "./records.js";

const MANIFEST_MEMBER = "export-manifest.json";
const DATASETS_ROOT = "project_config/datasets";
const RECIPES_ROOT = "project_config/recipes";
const BUNDLED_DATA_ROOT = "any_datasets_data";
const UPLOADS_ROOT = "uploads";
/**
 * Definition roots for the non-dataset flow objects a recipe channel can
 * reference. Their names live in the same flat namespace as dataset names, so
 * an untyped reference resolving here is not a dangling dataset reference.
 */
const NON_DATASET_OBJECT_ROOTS = [
	"project_config/managed_folders",
	"project_config/saved_models",
	"project_config/streaming_endpoints",
	"project_config/model_evaluation_stores",
];
/**
 * Reference `type` values that designate a non-dataset flow object. Refs
 * carrying one of these are validated against their own definition
 * namespace, never against the dataset definitions.
 */
const NON_DATASET_REFERENCE_TYPES: Record<string, true> = {
	MANAGED_FOLDER: true,
	FOLDER: true,
	SAVED_MODEL: true,
	MODEL: true,
	STREAMING_ENDPOINT: true,
	MODEL_EVALUATION_STORE: true,
};
/** Upper bound for parsed JSON members (manifest, recipes). */
const MAX_JSON_MEMBER_BYTES = 16 * 1024 * 1024;
/** Upper bound for residue text scanning of individual members. */
const MAX_RESIDUE_SCAN_BYTES = 1024 * 1024;

/**
 * Safety budgets applied by {@link inspectProjectArchive} while reading a
 * project archive. A small malicious archive must not be able to exhaust
 * CPU or memory during the pre-upload local inspection, so every limit is
 * enforced for members selected for inspection: members whose
 * central-directory record declares a compressed size or
 * expanded/compressed ratio above budget are never streamed, per-member and
 * aggregate expanded-byte overruns destroy the member stream immediately,
 * and archives with too many members are reported without opening any member
 * stream. All limits are per-inspection configuration: pass an options object
 * to adjust only what you need, otherwise the exported defaults apply.
 */
export interface ProjectArchiveInspectionLimits {
	/** Maximum number of central-directory members. Default: 100000. */
	maxMembers: number;
	/** Maximum declared compressed bytes of one streamed member. Default: 16 MiB. */
	maxCompressedBytesPerMember: number;
	/** Maximum expanded bytes streamed from one member. Default: 16 MiB. */
	maxExpandedBytesPerMember: number;
	/**
	 * Maximum declared expanded-to-compressed ratio of one member (zip-bomb
	 * guard, computed from the central-directory record before streaming).
	 * Default: 100. Legitimate archives with members compressing better
	 * than this need a higher limit to be inspected.
	 */
	maxCompressionRatio: number;
	/** Maximum total expanded bytes across all streamed members. Default: 64 MiB. */
	maxTotalExpandedBytes: number;
}

export interface ProjectArchiveInspectionOptions extends Partial<ProjectArchiveInspectionLimits> {
	/**
	 * Also stream members that are not parsed or scanned. This retains full
	 * archive size/CRC verification as an explicit opt-in; large archives may
	 * also need explicit limit overrides. Default: false.
	 */
	verifyAllMembers?: boolean;
}

export const PROJECT_ARCHIVE_DEFAULT_LIMITS: Readonly<ProjectArchiveInspectionLimits> = Object
	.freeze({
		maxMembers: 100_000,
		maxCompressedBytesPerMember: 16 * 1024 * 1024,
		maxExpandedBytesPerMember: 16 * 1024 * 1024,
		maxCompressionRatio: 100,
		maxTotalExpandedBytes: 64 * 1024 * 1024,
	},);

/** Merge per-call options onto the exported default inspection limits. */
function effectiveLimits(
	options: ProjectArchiveInspectionOptions,
): ProjectArchiveInspectionLimits {
	const merged: ProjectArchiveInspectionLimits = { ...PROJECT_ARCHIVE_DEFAULT_LIMITS, };
	for (const key of Object.keys(merged,) as (keyof ProjectArchiveInspectionLimits)[]) {
		const value = options[key];
		if (value !== undefined) merged[key] = value;
	}
	return merged;
}

export type ProjectArchiveIssueSeverity = "error" | "warning";

export interface ProjectArchiveIssue {
	severity: ProjectArchiveIssueSeverity;
	code: string;
	message: string;
	member?: string;
}

/**
 * One credential-bearing structure found in an archive member. Carries the
 * member path and the JSON key path / field name only, never the value.
 * - `member_name`: the member itself is a credential store (for example
 *   `project_config/apikeys.json`) and is not empty.
 * - `json_key`: a credential-named JSON key holds a non-empty string value
 *   (or a container of them), e.g. `$.standard.DHL_API_KEY` or a nested
 *   web-app `apiKey`.
 * - `list_variable`: a list-form `{name, value}` entry whose `name` is
 *   credential-named, e.g. `{name: "X_API_KEY", value: "..."}`.
 */
export interface ProjectArchiveCredentialFinding {
	member: string;
	rule: "member_name" | "json_key" | "list_variable";
	/** JSON path of the credential value inside the member (absent for `member_name`). */
	keyPath?: string;
	/** Credential-named key or list-form variable name (absent for `member_name`). */
	field?: string;
}

export interface ProjectArchiveInspection {
	filePath: string;
	sizeBytes: number;
	memberCount: number;
	sourceProjectKey?: string;
	valid: boolean;
	issues: ProjectArchiveIssue[];
	/**
	 * Credential inventory: member paths and key paths/field names of
	 * credential-bearing structures. Values are never included. Each finding
	 * is also summarized by a `credential_structure` warning issue.
	 */
	credentialFindings: ProjectArchiveCredentialFinding[];
}

interface OpenArchive {
	zip: StreamZip;
	records: StreamZip.ZipEntry[];
}

interface StreamedMember {
	bytes: number;
	crc: number;
	content: Buffer[] | undefined;
	/** True when accumulation stopped because the byte cap was reached. */
	truncated: boolean;
	/**
	 * False when the member stream ran to completion. `"member"` when the
	 * per-member expanded-byte budget was crossed, `"aggregate"` when the
	 * aggregate expanded-byte budget was crossed: the stream was destroyed
	 * immediately and its partial data is neither CRC- nor size-verifiable.
	 */
	aborted: false | "member" | "aggregate";
}

function stringField(record: Record<string, unknown>, key: string,): string | undefined {
	const value = record[key];
	return typeof value === "string" && value.trim().length > 0 ? value : undefined;
}

/**
 * Open a ZIP archive and enumerate every central-directory record via the
 * `entry` event, so duplicate member names stay visible (the `entries()` map
 * collapses them). Name validation is skipped here and performed separately,
 * so unsafe names are reported as issues instead of aborting the inspection.
 */
function openArchive(filePath: string,): Promise<OpenArchive> {
	const { promise, resolve, reject, } = Promise.withResolvers<OpenArchive>();
	let settled = false;
	const zip = new StreamZip({
		file: filePath,
		storeEntries: true,
		skipEntryNameValidation: true,
	},);
	const records: StreamZip.ZipEntry[] = [];
	zip.on("entry", (entry,) => {
		records.push(entry,);
	},);
	zip.on("error", (err,) => {
		if (!settled) {
			settled = true;
			try {
				zip.close();
			} catch {
				// Best effort: the fd is already held by this invalid handle.
			}
			reject(err,);
		}
	},);
	zip.on("ready", () => {
		if (!settled) {
			settled = true;
			resolve({ zip, records, },);
		}
	},);
	return promise;
}

function closeArchive(zip: StreamZip,): Promise<void> {
	const { promise, resolve, } = Promise.withResolvers<void>();
	zip.close(() => {
		resolve();
	},);
	return promise;
}

/** Independent member-path safety check (never trusts the library's own). */
function isUnsafeMemberPath(name: string,): boolean {
	if (name.length === 0 || name.includes("\0",)) return true;
	if (name.startsWith("/",) || name.startsWith("\\",)) return true;
	if (/^[A-Za-z]:/.test(name,)) return true;
	for (const segment of name.replace(/\\/g, "/",).split("/",)) {
		if (segment === "..") return true;
	}
	return false;
}

/**
 * Stream one member through a bounded-memory CRC-32/size check. The library's
 * own verification is bypassed for data-descriptor records (bit 3 set), so the
 * manual `Bun.hash.crc32` computation covers every record uniformly.
 *
 * When `accumulate` is set, buffered content never exceeds `bufferMaxBytes`:
 * the buffer is dropped as soon as the cap is reached while the member is
 * still streamed in full, so CRC/size verification stays complete and the size
 * mismatch (if the declared size lied) is still reported.
 *
 * The safety budgets bound decompression itself, not just buffering: once the
 * per-member expanded-byte budget (`expandedBytes`) or the aggregate
 * expanded-byte budget (`totalExpandedBytes`, tracked across members in
 * `tally`) is crossed, the member stream is destroyed immediately and no
 * further decompression or hashing happens. The caller must not compare the
 * partial CRC/size result, which is why the result carries `aborted`.
 */
function streamMember(
	zip: StreamZip,
	entry: StreamZip.ZipEntry,
	accumulate: boolean,
	bufferMaxBytes: number,
	limits: {
		/** Per-member expanded-byte cap; crossing it destroys the stream. */
		expandedBytes: number;
		/** Aggregate expanded-byte cap across all members. */
		totalExpandedBytes: number;
		/** Running total of expanded bytes across every streamed member. */
		tally: { expandedBytes: number; };
	},
): Promise<StreamedMember> {
	const { promise, resolve, reject, } = Promise.withResolvers<StreamedMember>();
	zip.stream(entry, (err, stm,) => {
		if (err) {
			return reject(err,);
		}
		if (!stm) {
			return reject(unexpectedResponseError("archive produced no member stream",),);
		}
		// StreamZip returns a Node Readable, but declares only its ReadableStream methods.
		const stream = stm as NodeJS.ReadableStream & { destroy(): void; };
		let bytes = 0;
		let crc = 0;
		let truncated = false;
		let aborted: false | "member" | "aggregate" = false;
		const content: Buffer[] | undefined = accumulate ? [] : undefined;
		const abort = (reason: "member" | "aggregate",) => {
			aborted = reason;
			stream.destroy();
			resolve({ bytes, crc, content: undefined, truncated, aborted, },);
		};
		stream.on("data", (chunk: Buffer | string,) => {
			if (aborted) return;
			const buffer = typeof chunk === "string" ? Buffer.from(chunk,) : chunk;
			bytes += buffer.length;
			limits.tally.expandedBytes += buffer.length;
			if (limits.tally.expandedBytes > limits.totalExpandedBytes) {
				return abort("aggregate",);
			}
			if (bytes > limits.expandedBytes) {
				return abort("member",);
			}
			crc = Bun.hash.crc32(buffer, crc,) >>> 0;
			if (!content || truncated) return;
			if (bytes > bufferMaxBytes) {
				truncated = true;
				content.length = 0;
				return;
			}
			content.push(buffer,);
		},);
		stream.on("end", () => {
			if (aborted) return;
			resolve({
				bytes,
				crc,
				content: truncated ? undefined : content,
				truncated,
				aborted: false,
			},);
		},);
		stream.on("error", (streamErr,) => {
			// A stream destroyed by a budget breach may surface a late error;
			// the result was already resolved and the partial data is unusable.
			if (aborted) return;
			reject(streamErr,);
		},);
	},);
	return promise;
}

function definitionNames(records: StreamZip.ZipEntry[], root: string,): Set<string> {
	const names = new Set<string>();
	const prefix = `${root}/`;
	for (const entry of records) {
		const name = entry.name;
		if (!entry.isDirectory && name.startsWith(prefix,) && name.endsWith(".json",)) {
			names.add(name.slice(prefix.length, -5,),);
		}
	}
	return names;
}

function datasetDefinitionNames(records: StreamZip.ZipEntry[],): Set<string> {
	return definitionNames(records, DATASETS_ROOT,);
}

function recipeDefinitionNames(records: StreamZip.ZipEntry[],): Set<string> {
	return definitionNames(records, RECIPES_ROOT,);
}

/**
 * Check dangling dataset references in recipe definitions: every `ref` under
 * `inputs`/`outputs` channel items that provably names a local dataset must
 * name a defined dataset. Refs to managed folders, saved models, streaming
 * endpoints or model evaluation stores, and project-qualified (`project.key`)
 * refs are not provable against the local dataset definitions and are never
 * treated as dangling datasets.
 */
function checkRecipeReferences(
	recipes: Map<string, unknown>,
	datasetNames: Set<string>,
	nonDatasetNames: Set<string>,
	issues: ProjectArchiveIssue[],
): void {
	for (const recipeName of [...recipes.keys(),].sort()) {
		const recipe = asRecord(recipes.get(recipeName,),);
		if (!recipe) continue;
		for (const direction of ["inputs", "outputs",]) {
			const channels = asRecord(recipe[direction],);
			if (!channels) continue;
			for (const [channelName, channelValue,] of Object.entries(channels,)) {
				const channel = asRecord(channelValue,);
				if (!channel) continue;
				const items = channel["items"];
				if (!Array.isArray(items,)) continue;
				const channelType = stringField(channel, "type",);
				for (const itemValue of items) {
					const item = asRecord(itemValue,) ?? {};
					const ref = stringField(item, "ref",);
					if (!ref) continue;
					// Project-qualified refs point at the source project's own
					// objects and cannot be proven or disproven locally.
					if (ref.includes(".",)) continue;
					const declaredType = stringField(item, "type",)
						?? stringField(item, "objectType",)
						?? stringField(item, "kind",)
						?? channelType;
					if (declaredType !== undefined) {
						const normalized = declaredType.trim().toUpperCase();
						if (NON_DATASET_REFERENCE_TYPES[normalized] === true) continue;
					}
					if (datasetNames.has(ref,) || nonDatasetNames.has(ref,)) continue;
					issues.push({
						severity: "error",
						code: "dataset_reference_unresolved",
						message:
							`recipe ${recipeName} has dangling dataset reference ${direction}.${channelName}.${ref}`,
						member: `${RECIPES_ROOT}/${recipeName}.json`,
					},);
				}
			}
		}
	}
}

/**
 * Check orphaned bundled-data members and recipe payload members: every
 * `any_datasets_data/`/`uploads/` root must correspond to a dataset
 * definition or a manifest entry, and every non-`.json` recipe member must
 * belong to a defined recipe.
 */
function checkOrphanMembers(
	records: StreamZip.ZipEntry[],
	recipeNames: Set<string>,
	anchoredDatasetNames: Set<string>,
	issues: ProjectArchiveIssue[],
): void {
	for (const root of [BUNDLED_DATA_ROOT, UPLOADS_ROOT,]) {
		const prefix = `${root}/`;
		const orphans = new Set<string>();
		for (const entry of records) {
			const name = entry.name;
			if (!name.startsWith(prefix,)) continue;
			const datasetName = name.slice(prefix.length,).split("/", 1,)[0];
			if (datasetName.length > 0 && !anchoredDatasetNames.has(datasetName,)) {
				orphans.add(`${root}/${datasetName}`,);
			}
		}
		for (const path of [...orphans,].sort()) {
			issues.push({
				severity: "error",
				code: "orphan_member",
				message: `archive member ${path} has no dataset definition or manifest entry`,
				member: path,
			},);
		}
	}

	const orphanPayloads = new Set<string>();
	const prefix = `${RECIPES_ROOT}/`;
	for (const entry of records) {
		const name = entry.name;
		if (entry.isDirectory || !name.startsWith(prefix,) || name.endsWith(".json",)) continue;
		const relative = name.slice(prefix.length,);
		const dotIndex = relative.lastIndexOf(".",);
		if (dotIndex <= 0) continue;
		const recipeName = relative.slice(0, dotIndex,);
		if (!recipeNames.has(recipeName,)) orphanPayloads.add(relative,);
	}
	for (const relative of [...orphanPayloads,].sort()) {
		issues.push({
			severity: "error",
			code: "orphan_member",
			message: `archive member ${prefix}${relative} has no corresponding recipe definition`,
			member: `${prefix}${relative}`,
		},);
	}
}

const CREDENTIAL_VALUE_RE =
	/\b(?:bearer\s+[A-Za-z0-9._~+/=_-]{8,})\b|(?:authorization|api[-_]?key|apikey|x-api-key)["'\s:=]+[A-Za-z0-9._~+/=_-]{16,}/gi;
const IDENTITY_EMAIL_RE =
	/(?<![:/?#&=])[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}(?![/])/g;
const POSIX_HOME_PATH_RE = /\/(?:Users|home)\/[^/\s"'<>,;)]+/g;
const WINDOWS_HOME_PATH_RE = /[A-Za-z]:\\Users\\[^\\\s"'<>,;)]+/g;
const IDENTITY_METADATA_KEY_RE =
	/\b(?:createdBy|lastModifiedBy|modifiedBy|author|creator|owner|username|ownerEmail|userEmail|email|login)\b\s*:/gi;

interface ResidueCounts {
	credential: number;
	email: number;
	homePath: number;
	metadataField: number;
}

function countResidue(text: string,): ResidueCounts {
	return {
		credential: (text.match(CREDENTIAL_VALUE_RE,) ?? []).length,
		email: (text.match(IDENTITY_EMAIL_RE,) ?? []).length,
		homePath: (text.match(POSIX_HOME_PATH_RE,) ?? []).length
			+ (text.match(WINDOWS_HOME_PATH_RE,) ?? []).length,
		metadataField: (text.match(IDENTITY_METADATA_KEY_RE,) ?? []).length,
	};
}

function residueIssue(member: string, counts: ResidueCounts,): ProjectArchiveIssue {
	const total = counts.credential + counts.email + counts.homePath + counts.metadataField;
	return {
		severity: "warning",
		code: "identity_residue",
		message: `member contains ${total} identity/history/machine-specific residue pattern(s)`
			+ ` (${counts.credential} credential-like, ${counts.email} email-like,`
			+ ` ${counts.homePath} local-path-like, ${counts.metadataField} identity metadata field-like)`,
		member,
	};
}

/** Cap on credential findings recorded per member, bounding inventory size. */
const MAX_CREDENTIAL_FINDINGS_PER_MEMBER = 200;
/** Deepest JSON nesting the credential walker follows. */
const MAX_CREDENTIAL_WALK_DEPTH = 32;
const PROJECT_CONFIG_ROOT = "project_config";
/** Credential-store member names under `project_config/` (api keys, secrets, credentials files). */
const CREDENTIAL_MEMBER_RE = /^(?:api[-_]?keys?|secrets?|credentials?)\.json$/i;
const CREDENTIAL_SINGLE_TOKENS: Record<string, true> = {
	secret: true,
	secrets: true,
	token: true,
	tokens: true,
	password: true,
	passwords: true,
	passwd: true,
	passphrase: true,
	credential: true,
	credentials: true,
	apikey: true,
	apikeys: true,
	auth: true,
	oauth: true,
	authorization: true,
};
/**
 * Trailing key words that describe a credential rather than hold one
 * (`tokenType`, `authMode`, `secretName`, `passwordColumn`, ...).
 */
const NON_SECRET_SUFFIX_TOKENS: Record<string, true> = {
	type: true,
	mode: true,
	method: true,
	kind: true,
	provider: true,
	column: true,
	columns: true,
	field: true,
	fields: true,
	name: true,
	names: true,
	label: true,
	description: true,
	url: true,
	uri: true,
	path: true,
	scope: true,
	scopes: true,
	format: true,
	policy: true,
	enabled: true,
	required: true,
};

/** Split `DHL_API_KEY`, `apiKey`, `x-api-key` and `APIKey` into lower-case words. */
function keyTokens(key: string,): string[] {
	return key
		.replace(/([a-z0-9])([A-Z])/g, "$1 $2",)
		.replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2",)
		.split(/[^A-Za-z0-9]+/,)
		.filter((token,) => token.length > 0,)
		.map((token,) => token.toLowerCase(),);
}

function isCredentialName(key: string,): boolean {
	const tokens = keyTokens(key,);
	const last = tokens.at(-1,);
	if (last !== undefined && NON_SECRET_SUFFIX_TOKENS[last] === true) return false;
	for (let i = 0; i < tokens.length; i++) {
		const token = tokens[i];
		if (CREDENTIAL_SINGLE_TOKENS[token] === true) return true;
		const next = tokens[i + 1];
		if (
			(token === "api" || token === "private") && (next === "key" || next === "keys")
		) return true;
	}
	return false;
}

/** Non-empty string that is not a pure `${VARIABLE}` reference. */
function isLiteralSecretValue(value: unknown,): boolean {
	if (typeof value !== "string") return false;
	const trimmed = value.trim();
	return trimmed.length > 0 && !/^\$\{[^}]*\}$/.test(trimmed,);
}

/** True for null, empty strings and containers holding only such values. */
function isEmptyJsonValue(value: unknown,): boolean {
	if (value === null || value === undefined) return true;
	if (typeof value === "string") return value.trim().length === 0;
	if (Array.isArray(value,)) return value.every(isEmptyJsonValue,);
	if (typeof value === "object") return Object.values(value,).every(isEmptyJsonValue,);
	return false;
}

function jsonPathSegment(key: string,): string {
	const safe = key.length > 80 ? `${key.slice(0, 80,)}...` : key;
	return /^[A-Za-z_$][\w$]*$/.test(safe,) ? `.${safe}` : `[${JSON.stringify(safe,)}]`;
}

/**
 * Structural credential detection for one `project_config/` member: the
 * member-name rule plus a JSON-aware key walk. Only member paths and key
 * paths/field names are returned, never values.
 */
function collectCredentialFindings(
	member: string,
	text: string,
): ProjectArchiveCredentialFinding[] {
	const findings: ProjectArchiveCredentialFinding[] = [];
	const full = () => findings.length >= MAX_CREDENTIAL_FINDINGS_PER_MEMBER;
	let parsed: unknown;
	let isJson = false;
	try {
		parsed = JSON.parse(text,);
		isJson = true;
	} catch {
		// Not JSON: only the member-name rule can apply.
	}
	const basename = member.slice(member.lastIndexOf("/",) + 1,);
	if (CREDENTIAL_MEMBER_RE.test(basename,)) {
		const empty = isJson ? isEmptyJsonValue(parsed,) : text.trim().length === 0;
		if (!empty) findings.push({ member, rule: "member_name", },);
	}
	if (!isJson) return findings;

	const visit = (
		node: unknown,
		path: string,
		inCredential: boolean,
		field: string,
		depth: number,
	) => {
		if (full() || depth > MAX_CREDENTIAL_WALK_DEPTH) return;
		if (typeof node === "string") {
			if (inCredential && isLiteralSecretValue(node,)) {
				findings.push({ member, rule: "json_key", keyPath: path, field, },);
			}
			return;
		}
		if (Array.isArray(node,)) {
			node.forEach((item, index,) =>
				visit(item, `${path}[${index}]`, inCredential, field, depth + 1,),
			);
			return;
		}
		if (node === null || typeof node !== "object") return;
		const record = node as Record<string, unknown>;
		const name = record["name"];
		if (
			typeof name === "string"
			&& isCredentialName(name,)
			&& isLiteralSecretValue(record["value"],)
			&& !full()
		) {
			const shownName = name.length > 80 ? `${name.slice(0, 80,)}...` : name;
			findings.push({ member, rule: "list_variable", keyPath: path, field: shownName, },);
		}
		for (const [key, value,] of Object.entries(record,)) {
			if (full()) return;
			const childPath = `${path}${jsonPathSegment(key,)}`;
			const credentialKey = isCredentialName(key,);
			const leafInContext = inCredential
				&& NON_SECRET_SUFFIX_TOKENS[keyTokens(key,).at(-1,) ?? ""] !== true;
			if (typeof value === "string") {
				if ((credentialKey || leafInContext) && isLiteralSecretValue(value,)) {
					findings.push({ member, rule: "json_key", keyPath: childPath, field: key, },);
				}
			} else {
				visit(value, childPath, inCredential || credentialKey, key, depth + 1,);
			}
		}
	};
	visit(parsed, "$", false, "", 0,);
	return findings;
}

/** Visible warning for a scannable member that could not be scanned for residue and credentials. */
function residueScanSkippedIssue(member: string,): ProjectArchiveIssue {
	return {
		severity: "warning",
		code: "residue_scan_skipped",
		message: `member exceeds the ${MAX_RESIDUE_SCAN_BYTES}-byte residue scan limit and was not`
			+ " scanned for credentials, identity or machine-specific residue",
		member,
	};
}

/** Deterministic inventory ordering: member, then key path. */
function sortCredentialFindings(findings: ProjectArchiveCredentialFinding[],): void {
	findings.sort((a, b,) =>
		a.member.localeCompare(b.member,)
		|| (a.keyPath ?? "").localeCompare(b.keyPath ?? "",)
		|| a.rule.localeCompare(b.rule,),
	);
}

/** Deterministic issue ordering: severity, then code, member, message. */
function sortIssues(issues: ProjectArchiveIssue[],): ProjectArchiveIssue[] {
	issues.sort((a, b,) => {
		const severityOrder = a.severity === b.severity ? 0 : a.severity === "error" ? -1 : 1;
		return (
			severityOrder
			|| a.code.localeCompare(b.code,)
			|| (a.member ?? "").localeCompare(b.member ?? "",)
			|| a.message.localeCompare(b.message,)
		);
	},);
	return issues;
}

/**
 * Inspect a DSS project export ZIP archive without extracting anything to
 * disk: enumerate every central-directory record, validate member paths
 * independently, stream only members needed for parsing or residue scanning,
 * parse `export-manifest.json` and the source project key, and run the generic
 * dangling-reference/orphan-member graph checks. Streamed members receive a
 * size/CRC-32 check with bounded memory (manual `Bun.hash.crc32`, covering
 * data-descriptor records). Identity, history and machine-specific residue is
 * reported only as warnings carrying member paths and pattern counts, never
 * matched values. Set `verifyAllMembers` to opt into size/CRC verification for
 * every file member.
 *
 * Safety budgets (see {@link ProjectArchiveInspectionLimits}) bound every
 * amount of work: archives with more members than `maxMembers` are reported
 * without opening any member stream, members whose central-directory record
 * declares a compressed size or compression ratio above budget are skipped
 * without being read, and per-member/aggregate expanded-byte overruns
 * destroy the member stream immediately. Pass an options object to customize
 * the budgets for a single inspection; automatic callers use the exported
 * defaults and do not verify otherwise uninspected member contents.
 */
export async function inspectProjectArchive(
	filePath: string,
	options: ProjectArchiveInspectionOptions = {},
): Promise<ProjectArchiveInspection> {
	const limits = effectiveLimits(options,);
	const verifyAllMembers = options.verifyAllMembers === true;
	let sizeBytes = 0;
	let statError: ProjectArchiveIssue | undefined;
	try {
		const info = await stat(filePath,);
		if (!info.isFile()) {
			statError = {
				severity: "error",
				code: "archive_not_regular_file",
				message: "archive path is not a regular file",
			};
		} else if (info.size === 0) {
			statError = {
				severity: "error",
				code: "archive_empty",
				message: "archive file is empty",
			};
		}
		sizeBytes = info.size;
	} catch {
		statError = {
			severity: "error",
			code: "archive_not_regular_file",
			message: "archive path does not exist or cannot be read",
		};
	}

	const issues: ProjectArchiveIssue[] = [];
	if (statError) {
		issues.push(statError,);
		return {
			filePath,
			sizeBytes,
			memberCount: 0,
			valid: false,
			issues,
			credentialFindings: [],
		};
	}

	let zip: StreamZip | undefined;
	let records: StreamZip.ZipEntry[] = [];
	try {
		const opened = await openArchive(filePath,);
		zip = opened.zip;
		records = opened.records;
	} catch {
		issues.push({
			severity: "error",
			code: "archive_invalid_zip",
			message: "archive is not a valid ZIP archive",
		},);
		return {
			filePath,
			sizeBytes,
			memberCount: 0,
			valid: false,
			issues,
			credentialFindings: [],
		};
	}

	try {
		// The member-count budget bounds inspection work per archive. When it
		// is exceeded no member stream is opened: the archive reports a single
		// error and cannot be imported.
		if (records.length > limits.maxMembers) {
			issues.push({
				severity: "error",
				code: "member_count_exceeded",
				message:
					`archive contains ${records.length} members, above the inspection limit of ${limits.maxMembers}`,
			},);
			return {
				filePath,
				sizeBytes,
				memberCount: records.length,
				valid: false,
				issues,
				credentialFindings: [],
			};
		}
		const memberCounts = new Map<string, number>();
		for (const entry of records) {
			memberCounts.set(entry.name, (memberCounts.get(entry.name,) ?? 0) + 1,);
			if (isUnsafeMemberPath(entry.name,)) {
				issues.push({
					severity: "error",
					code: "unsafe_member_path",
					message: "member path is not a safe relative path",
					member: entry.name,
				},);
			}
		}
		for (const name of [...memberCounts.keys(),].sort()) {
			const count = memberCounts.get(name,) ?? 0;
			if (count > 1) {
				issues.push({
					severity: "error",
					code: "duplicate_member_name",
					message: `archive member name appears ${count} times in the central directory`,
					member: name,
				},);
			}
		}

		const manifestJson = new Map<string, unknown>();
		const recipes = new Map<string, unknown>();
		const tally = { expandedBytes: 0, };
		let aggregateAborted = false;
		const credentialFindings: ProjectArchiveCredentialFinding[] = [];
		for (const entry of records) {
			if (!entry.isFile) continue;
			const name = entry.name;
			const isManifest = name === MANIFEST_MEMBER;
			const isRecipeJson = name.startsWith(`${RECIPES_ROOT}/`,) && name.endsWith(".json",);
			if (isManifest && entry.size > MAX_JSON_MEMBER_BYTES) {
				issues.push({
					severity: "error",
					code: "manifest_too_large",
					message: "export-manifest.json member is too large to inspect",
					member: name,
				},);
			}
			if (isRecipeJson && entry.size > MAX_JSON_MEMBER_BYTES) {
				issues.push({
					severity: "warning",
					code: "member_json_too_large",
					message: "recipe definition member is too large to inspect for references",
					member: name,
				},);
			}
			const parseCandidate = (isManifest || isRecipeJson) && entry.size <= MAX_JSON_MEMBER_BYTES;
			const matchesScanPrefix = isManifest
				|| name.startsWith(`${PROJECT_CONFIG_ROOT}/`,)
				|| name.startsWith(`${BUNDLED_DATA_ROOT}/`,)
				|| name.startsWith(`${UPLOADS_ROOT}/`,);
			const scanCandidate = matchesScanPrefix && entry.size <= MAX_RESIDUE_SCAN_BYTES;
			if (matchesScanPrefix && !scanCandidate) {
				issues.push(residueScanSkippedIssue(name,),);
			}
			// Automatic inspection does not inflate payload members that are not
			// parsed or scanned. Full-member integrity verification is available
			// only through an explicit opt-in and remains subject to every budget.
			if (!parseCandidate && !scanCandidate && !verifyAllMembers) continue;
			// Budgets computed from the central-directory record abort before
			// any decompression work: a member whose declared compressed size
			// or expanded/compressed ratio is above budget is never streamed.
			if (entry.compressedSize > limits.maxCompressedBytesPerMember) {
				issues.push({
					severity: "error",
					code: "member_compressed_size_exceeded",
					message:
						`member ${name}: declared compressed size exceeds the inspection limit and was not read`,
					member: name,
				},);
				continue;
			}
			if (
				entry.compressedSize > 0
				&& entry.size / entry.compressedSize > limits.maxCompressionRatio
			) {
				issues.push({
					severity: "error",
					code: "member_compression_ratio_exceeded",
					message:
						`member ${name}: declared compression ratio exceeds the inspection limit and was not read`,
					member: name,
				},);
				continue;
			}
			let streamed: StreamedMember | undefined;
			try {
				// The buffering cap applies to actual streamed bytes, not the
				// declared size: a member can declare a small size and still
				// inflate arbitrarily, which must not be buffered unbounded.
				// The expanded-byte budgets bound decompression itself and
				// destroy the member stream the moment one is crossed.
				streamed = await streamMember(
					zip,
					entry,
					parseCandidate || scanCandidate,
					parseCandidate
						? MAX_JSON_MEMBER_BYTES
						: scanCandidate
						? MAX_RESIDUE_SCAN_BYTES
						: Number.POSITIVE_INFINITY,
					{
						expandedBytes: limits.maxExpandedBytesPerMember,
						totalExpandedBytes: limits.maxTotalExpandedBytes,
						tally,
					},
				);
			} catch (streamErr) {
				streamed = undefined;
				const prefix = `member ${name}: `;
				if (streamErr instanceof Error && /CRC/i.test(streamErr.message,)) {
					issues.push({
						severity: "error",
						code: "member_crc_mismatch",
						message: `${prefix}data CRC-32 does not match its central-directory record`,
						member: name,
					},);
				} else if (streamErr instanceof Error && /Invalid size/i.test(streamErr.message,)) {
					issues.push({
						severity: "error",
						code: "member_size_mismatch",
						message: `${prefix}data length does not match its central-directory record`,
						member: name,
					},);
				} else {
					issues.push({
						severity: "error",
						code: "member_unreadable",
						message: `${prefix}data cannot be read from archive`,
						member: name,
					},);
				}
			}
			if (!streamed) continue;
			if (streamed.aborted) {
				issues.push(
					streamed.aborted === "aggregate"
						? {
							severity: "error",
							code: "aggregate_inflation_limit_exceeded",
							message:
								`member ${name}: aggregate expanded bytes exceed the inspection budget; remaining members were not inspected`,
							member: name,
						}
						: {
							severity: "error",
							code: "member_inflation_limit_exceeded",
							message:
								`member ${name}: data exceeds the per-member expanded-byte inspection budget and was not fully inspected`,
							member: name,
						},
				);
				if (streamed.aborted === "aggregate") {
					aggregateAborted = true;
					break;
				}
				continue;
			}
			if (streamed.bytes !== entry.size) {
				issues.push({
					severity: "error",
					code: "member_size_mismatch",
					message: `member ${name}: data length does not match its central-directory record`,
					member: name,
				},);
			}
			if (streamed.crc !== entry.crc) {
				issues.push({
					severity: "error",
					code: "member_crc_mismatch",
					message: `member ${name}: data CRC-32 does not match its central-directory record`,
					member: name,
				},);
			}
			if (streamed.truncated) {
				issues.push({
					severity: isManifest ? "error" : "warning",
					code: "member_size_limit_exceeded",
					message:
						`member ${name}: data exceeds the inspection byte limit and was not buffered for parsing`,
					member: name,
				},);
				if (scanCandidate) issues.push(residueScanSkippedIssue(name,),);
			}
			const content = streamed.content;
			if (!content) continue;
			const buffer = Buffer.concat(content,);
			if (parseCandidate && isManifest) {
				try {
					manifestJson.set(name, JSON.parse(buffer.toString("utf8",),),);
				} catch {
					issues.push({
						severity: "error",
						code: "manifest_invalid_json",
						message: "export-manifest.json is not valid JSON",
						member: name,
					},);
				}
			}
			if (parseCandidate && isRecipeJson) {
				try {
					recipes.set(
						name.slice(RECIPES_ROOT.length + 1, -5,),
						JSON.parse(buffer.toString("utf8",),),
					);
				} catch {
					// Recipe graph is not provable from this member; the ported
					// reference check skips unparseable recipes silently.
				}
			}
			if (scanCandidate && buffer.length <= MAX_RESIDUE_SCAN_BYTES) {
				const text = buffer.toString("utf8",);
				const counts = countResidue(text,);
				if (counts.credential + counts.email + counts.homePath + counts.metadataField > 0) {
					issues.push(residueIssue(name, counts,),);
				}
				if (name.startsWith(`${PROJECT_CONFIG_ROOT}/`,)) {
					const found = collectCredentialFindings(name, text,);
					if (found.length > 0) {
						credentialFindings.push(...found,);
						issues.push({
							severity: "warning",
							code: "credential_structure",
							message: `member contains ${found.length} credential-bearing structure(s);`
								+ " see the credential inventory for key paths (values are never reported)",
							member: name,
						},);
					}
				}
			}
		}
		// Once the aggregate expanded-byte budget is crossed, remaining
		// members were not inspected: report the budget issue and stop, so no
		// manifest/graph conclusion is drawn from the partial inspection.
		if (aggregateAborted) {
			sortIssues(issues,);
			sortCredentialFindings(credentialFindings,);
			return {
				filePath,
				sizeBytes,
				memberCount: records.length,
				sourceProjectKey: undefined,
				valid: false,
				issues,
				credentialFindings,
			};
		}
		let sourceProjectKey: string | undefined;
		let manifestDatasetNames: Set<string> | undefined;
		const manifestMember = manifestJson.get(MANIFEST_MEMBER,);
		const manifest = asRecord(manifestMember,);
		if (manifestMember === undefined) {
			issues.push({
				severity: "error",
				code: "manifest_missing",
				message: "archive does not contain export-manifest.json",
			},);
		} else if (!manifest) {
			issues.push({
				severity: "error",
				code: "manifest_invalid_json",
				message: "export-manifest.json is not a valid JSON object",
			},);
		} else {
			sourceProjectKey = stringField(manifest, "originalProjectKey",)
				?? stringField(manifest, "projectKey",);
			if (!sourceProjectKey) {
				issues.push({
					severity: "error",
					code: "manifest_project_key_missing",
					message: "export-manifest.json does not declare a source project key",
					member: MANIFEST_MEMBER,
				},);
			}
			const actualContent = asRecord(manifest["actualContent"],);
			const included = actualContent?.["includedDatasets"];
			if (Array.isArray(included,)) {
				const names = new Set<string>();
				for (const itemValue of included) {
					const item = asRecord(itemValue,);
					const name = stringField(item ?? {}, "name",);
					if (name) names.add(name,);
				}
				manifestDatasetNames = names;
			}
		}

		const datasetNames = datasetDefinitionNames(records,);
		const nonDatasetNames = new Set<string>();
		for (const root of NON_DATASET_OBJECT_ROOTS) {
			for (const name of definitionNames(records, root,)) {
				nonDatasetNames.add(name,);
			}
		}
		const anchored = new Set(datasetNames,);
		for (const name of manifestDatasetNames ?? []) {
			anchored.add(name,);
		}
		const recipeNames = recipeDefinitionNames(records,);
		checkRecipeReferences(recipes, datasetNames, nonDatasetNames, issues,);
		checkOrphanMembers(records, recipeNames, anchored, issues,);

		sortIssues(issues,);
		sortCredentialFindings(credentialFindings,);

		return {
			filePath,
			sizeBytes,
			memberCount: records.length,
			sourceProjectKey,
			valid: !issues.some((issue,) => issue.severity === "error",),
			issues,
			credentialFindings,
		};
	} finally {
		if (zip) {
			try {
				await closeArchive(zip,);
			} catch {
				// The archive is already unreadable; the fd is released on best
				// effort only. Errors here do not change the inspection result.
			}
		}
	}
}

/**
 * Like `inspectProjectArchive`, but throws a `ClientValidationError` with the
 * `validation_failed` code when the inspection contains any error-severity
 * issue, so the archive cannot be imported.
 */
export async function assertImportableProjectArchive(
	filePath: string,
	options: ProjectArchiveInspectionOptions = {},
): Promise<ProjectArchiveInspection> {
	const inspection = await inspectProjectArchive(filePath, options,);
	const errorCount = inspection.issues.filter((issue,) => issue.severity === "error",).length;
	if (errorCount > 0) {
		throw new ClientValidationError(
			`project archive is not importable: ${errorCount} validation error(s) found`,
			"validation_failed",
			undefined,
			{ filePath: inspection.filePath, issues: inspection.issues, },
		);
	}
	return inspection;
}
