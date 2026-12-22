import { createHmac, timingSafeEqual, } from "node:crypto";
import * as fs from "node:fs";
import { ClientValidationError, } from "../../errors.js";
import type { ProjectPermissions, } from "../../resources/projects.js";
import { canonicalDssUrl, } from "../../utils/dss-url.js";
import { asRecord, } from "../../utils/records.js";
import { compareStrings, } from "../../utils/stable-hash.js";
import { parseJsonObject, stableHash, stableJson, } from "../coerce.js";
import { UsageError, } from "../usage.js";

/**
 * Version 4 authenticates every effective snapshot field with an external key,
 * and binds the payload to its restore purpose. Earlier versions are refused.
 */
export const APP_PERMISSIONS_SNAPSHOT_VERSION = 4;
export const APP_PERMISSIONS_SNAPSHOT_ACTION = "restore-project-permissions";

const SNAPSHOT_AUTHENTICATION_KEY_MIN_BYTES = 32;
const SHA256_HEX_PATTERN = /^[0-9a-f]{64}$/;

/** Snapshots hold access-control rules: keep them owner-only on disk. */
const SNAPSHOT_FILE_MODE = 0o600;

/**
 * Open for writing *without* `O_TRUNC`: truncation must wait until the descriptor
 * has been narrowed to owner-only. `O_NOFOLLOW`, where the platform defines it,
 * refuses a symlinked destination so a hostile link cannot redirect the snapshot —
 * or the permission change itself — onto another file.
 */
const SNAPSHOT_OPEN_FLAGS = fs.constants.O_WRONLY | fs.constants.O_CREAT
	| (typeof fs.constants.O_NOFOLLOW === "number" ? fs.constants.O_NOFOLLOW : 0);

export interface AppPermissionsSnapshot {
	version: number;
	action: typeof APP_PERMISSIONS_SNAPSHOT_ACTION;
	projectKey: string;
	/** Canonical base URL of the DSS server these rules were read from. */
	dssUrl: string;
	/** Hash of the concrete project incarnation these rules were read from. */
	projectIncarnationHash: string;
	capturedAt: string;
	/** HMAC-SHA-256 over every other accepted field, using the external snapshot key. */
	hash: string;
	/** Public comparison digest; authenticity comes from the enclosing keyed `hash`. */
	permissionsHash: string;
	permissions: ProjectPermissions;
}

type AppPermissionsSnapshotPayload = Omit<AppPermissionsSnapshot, "hash">;

export type AppPermissionsDifferenceStatus = "added" | "removed" | "changed";

export interface AppPermissionsDifference {
	path: string;
	status: AppPermissionsDifferenceStatus;
	backup?: unknown;
	current?: unknown;
}

export interface AppPermissionsDiff {
	changed: boolean;
	differences: AppPermissionsDifference[];
}

/**
 * Canonical hash of a permissions payload. Key order and unknown DSS fields are
 * normalized by `stableJson`, so re-serializing a snapshot never changes the hash.
 */
export function appPermissionsHash(permissions: unknown,): string {
	return stableHash(permissions,);
}

function appPermissionsSnapshotHash(
	payload: AppPermissionsSnapshotPayload,
	authenticationKey: Uint8Array,
): string {
	if (authenticationKey.byteLength < SNAPSHOT_AUTHENTICATION_KEY_MIN_BYTES) {
		throw new UsageError(
			`App permissions snapshot authentication requires a key of at least ${SNAPSHOT_AUTHENTICATION_KEY_MIN_BYTES} bytes.`,
			"validation_failed",
		);
	}
	return createHmac("sha256", authenticationKey,).update(stableJson(payload,),).digest("hex",);
}

function authenticatedHashesEqual(actual: string, expected: string,): boolean {
	if (!SHA256_HEX_PATTERN.test(actual,) || !SHA256_HEX_PATTERN.test(expected,)) return false;
	return timingSafeEqual(Buffer.from(actual, "hex",), Buffer.from(expected, "hex",),);
}

/** Read the secret HMAC key from storage separate from the snapshot artifact. */
export async function readAppPermissionsSnapshotKey(filePath: string,): Promise<Buffer> {
	let key: Buffer;
	try {
		key = await fs.promises.readFile(filePath,);
	} catch (error) {
		const cause = (error as NodeJS.ErrnoException).code;
		throw new UsageError(
			`Cannot read app permissions snapshot key ${filePath}.`,
			"validation_failed",
			"Provide a readable key file kept separately from the snapshot artifact.",
			{ filePath, ...(cause ? { cause, } : {}), },
		);
	}
	if (key.length < SNAPSHOT_AUTHENTICATION_KEY_MIN_BYTES) {
		throw new UsageError(
			`App permissions snapshot key ${filePath} must contain at least ${SNAPSHOT_AUTHENTICATION_KEY_MIN_BYTES} bytes.`,
			"validation_failed",
			"Use a cryptographically random key and keep it separately from the snapshot artifact.",
			{ filePath, minimumBytes: SNAPSHOT_AUTHENTICATION_KEY_MIN_BYTES, actualBytes: key.length, },
		);
	}
	return key;
}

export function buildAppPermissionsSnapshot(
	projectKey: string,
	dssUrl: string,
	projectIncarnationHash: string,
	permissions: ProjectPermissions,
	authenticationKey: Uint8Array,
	capturedAt: string = new Date().toISOString(),
): AppPermissionsSnapshot {
	const version = APP_PERMISSIONS_SNAPSHOT_VERSION;
	const action = APP_PERMISSIONS_SNAPSHOT_ACTION;
	const boundUrl = canonicalDssUrl(dssUrl,);
	if (boundUrl.length === 0) {
		throw new UsageError(
			"Cannot capture an app permissions snapshot without the DSS server URL it was read from.",
			"validation_failed",
		);
	}
	if (!/^[0-9a-f]{64}$/.test(projectIncarnationHash,)) {
		throw new UsageError(
			"Cannot capture an app permissions snapshot without a valid project-incarnation hash.",
			"validation_failed",
		);
	}
	const permissionsHash = appPermissionsHash(permissions,);
	const payload: AppPermissionsSnapshotPayload = {
		version,
		action,
		projectKey,
		dssUrl: boundUrl,
		projectIncarnationHash,
		capturedAt,
		permissionsHash,
		permissions,
	};
	const hash = appPermissionsSnapshotHash(payload, authenticationKey,);
	return {
		...payload,
		hash,
	};
}

/** Drain the payload: one `writeSync` may cover only part of the buffer. */
function writeAllSync(fd: number, payload: Buffer,): void {
	let offset = 0;
	while (offset < payload.length) {
		const written = fs.writeSync(fd, payload, offset, payload.length - offset, offset,);
		if (written <= 0) {
			throw new ClientValidationError(
				`Stalled writing app permissions snapshot at byte ${offset}.`,
				"internal_error",
			);
		}
		offset += written;
	}
}

/**
 * Write a snapshot as owner-only JSON. Access-control rules must never sit on disk
 * under wider permissions: `writeFileSync`'s `mode` is ignored for an existing file
 * and a trailing `chmod` would publish the payload first, so the descriptor is
 * clamped to 0600 before the file is truncated or written.
 */
export function writeAppPermissionsSnapshot(
	filePath: string,
	snapshot: AppPermissionsSnapshot,
): void {
	// Serialize before touching the filesystem: a serialization fault must not
	// truncate or half-overwrite an existing snapshot.
	const payload = Buffer.from(`${JSON.stringify(snapshot, null, 2,)}\n`, "utf-8",);
	const fd = fs.openSync(filePath, SNAPSHOT_OPEN_FLAGS, SNAPSHOT_FILE_MODE,);
	let wrote = false;
	try {
		fs.fchmodSync(fd, SNAPSHOT_FILE_MODE,);
		fs.ftruncateSync(fd, 0,);
		writeAllSync(fd, payload,);
		wrote = true;
	} finally {
		if (wrote) {
			fs.closeSync(fd,);
		} else {
			try {
				fs.closeSync(fd,);
			} catch {
				// Keep the original failure: a close fault must not mask it.
			}
		}
	}
}

function requiredSnapshotString(
	record: Record<string, unknown>,
	field: string,
	source: string,
): string {
	const value = record[field];
	if (typeof value !== "string" || value.trim().length === 0) {
		throw new UsageError(
			`${source} is not an app permissions snapshot: "${field}" must be a non-empty string.`,
			"validation_failed",
		);
	}
	return value;
}

const SNAPSHOT_FIELDS = [
	"action",
	"capturedAt",
	"dssUrl",
	"hash",
	"permissions",
	"permissionsHash",
	"projectIncarnationHash",
	"projectKey",
	"version",
] as const;

function assertSnapshotFields(record: Record<string, unknown>, source: string,): void {
	const fields = Object.keys(record,).sort(compareStrings,);
	if (
		fields.length === SNAPSHOT_FIELDS.length
		&& fields.every((field, index,) => field === SNAPSHOT_FIELDS[index],)
	) return;
	throw new UsageError(
		`${source} is not an app permissions snapshot: its fields do not match version ${APP_PERMISSIONS_SNAPSHOT_VERSION}.`,
		"validation_failed",
		"Re-run `dss app permissions-snapshot` to capture a current authenticated snapshot.",
	);
}

/** Validate envelope shape, version, and keyed authenticity. Never echoes permission payloads. */
export function parseAppPermissionsSnapshot(
	text: string,
	source: string,
	authenticationKey: Uint8Array,
): AppPermissionsSnapshot {
	const record = parseJsonObject(text, source,);
	const version = record["version"];
	if (typeof version !== "number" || !Number.isInteger(version,)) {
		throw new UsageError(
			`${source} is not an app permissions snapshot: "version" must be an integer.`,
			"validation_failed",
		);
	}
	if (version !== APP_PERMISSIONS_SNAPSHOT_VERSION) {
		throw new UsageError(
			`${source} has unsupported snapshot version ${String(version,)} (expected ${
				String(APP_PERMISSIONS_SNAPSHOT_VERSION,)
			}).`,
			"validation_failed",
			version < APP_PERMISSIONS_SNAPSHOT_VERSION
				? "Older snapshots are not authenticated by an external key and cannot safely authorize permission changes. Re-run `dss app permissions-snapshot` with --snapshot-key-file to capture a current snapshot."
				: undefined,
		);
	}
	assertSnapshotFields(record, source,);
	const action = requiredSnapshotString(record, "action", source,);
	if (action !== APP_PERMISSIONS_SNAPSHOT_ACTION) {
		throw new UsageError(
			`${source} has an unsupported snapshot action.`,
			"validation_failed",
			"Refusing to reinterpret a snapshot created for another action.",
		);
	}
	const projectKey = requiredSnapshotString(record, "projectKey", source,);
	const dssUrl = requiredSnapshotString(record, "dssUrl", source,);
	const projectIncarnationHash = requiredSnapshotString(
		record,
		"projectIncarnationHash",
		source,
	);
	const capturedAt = requiredSnapshotString(record, "capturedAt", source,);
	const hash = requiredSnapshotString(record, "hash", source,);
	const permissionsHash = requiredSnapshotString(record, "permissionsHash", source,);
	const permissions = asRecord(record["permissions"],);
	if (!permissions) {
		throw new UsageError(
			`${source} is not an app permissions snapshot: "permissions" must be a JSON object.`,
			"validation_failed",
		);
	}
	const payload: AppPermissionsSnapshotPayload = {
		version,
		action: APP_PERMISSIONS_SNAPSHOT_ACTION,
		projectKey,
		dssUrl,
		projectIncarnationHash,
		capturedAt,
		permissionsHash,
		permissions,
	};
	const actualHash = appPermissionsSnapshotHash(payload, authenticationKey,);
	if (!authenticatedHashesEqual(actualHash, hash,)) {
		throw new UsageError(
			`${source} failed its authentication check. Refusing to use an unsigned or hand-edited snapshot.`,
			"validation_failed",
			"Use the key that captured this snapshot, or capture a fresh snapshot with --snapshot-key-file.",
		);
	}
	const actualPermissionsHash = appPermissionsHash(permissions,);
	if (actualPermissionsHash !== permissionsHash) {
		throw new UsageError(
			`${source} contains inconsistent permission hashes. Refusing to use a corrupted snapshot.`,
			"validation_failed",
			"Re-run `dss app permissions-snapshot` to capture a fresh snapshot.",
		);
	}
	return {
		version,
		action: APP_PERMISSIONS_SNAPSHOT_ACTION,
		projectKey,
		dssUrl,
		projectIncarnationHash,
		capturedAt,
		hash,
		permissionsHash,
		permissions,
	};
}

export async function readAppPermissionsSnapshot(
	filePath: string,
	authenticationKey: Uint8Array,
): Promise<AppPermissionsSnapshot> {
	let text: string;
	try {
		text = await fs.promises.readFile(filePath, "utf-8",);
	} catch (error) {
		const message = error instanceof Error ? error.message : String(error,);
		throw new UsageError(
			`Cannot read app permissions snapshot ${filePath}: ${message}`,
			"validation_failed",
		);
	}
	return parseAppPermissionsSnapshot(text, filePath, authenticationKey,);
}

/**
 * Refuse to use a snapshot outside the exact project *and* DSS server it was captured
 * from. Access-control rules are server-scoped: the same project key, users, and groups
 * exist on other instances with different meaning, so replaying a snapshot elsewhere can
 * silently grant or revoke access. Runs before any live permission read or write.
 */
export function assertAppPermissionsSnapshotBinding(
	snapshot: AppPermissionsSnapshot,
	targetProjectKey: string,
	currentDssUrl: string,
	currentProjectIncarnationHash?: string,
): void {
	if (snapshot.projectKey !== targetProjectKey) {
		throw new UsageError(
			`Snapshot was captured from project ${snapshot.projectKey} but the target project is ${targetProjectKey}. Refusing to restore permissions across projects.`,
			"validation_failed",
			`Pass --project-key ${snapshot.projectKey} to restore the project the snapshot came from.`,
		);
	}
	const bound = canonicalDssUrl(snapshot.dssUrl,);
	const current = canonicalDssUrl(currentDssUrl,);
	if (bound !== current) {
		throw new UsageError(
			`Snapshot was captured from DSS server ${bound} but the configured server is ${current}. Refusing to use permissions across DSS servers.`,
			"validation_failed",
			`Point the CLI at ${bound} to use this snapshot, or capture a fresh snapshot from ${current}.`,
			{ projectKey: snapshot.projectKey, snapshotDssUrl: bound, currentDssUrl: current, },
		);
	}
	if (currentProjectIncarnationHash === undefined) return;
	if (snapshot.projectIncarnationHash === currentProjectIncarnationHash) return;
	throw new UsageError(
		`Snapshot was captured from a different incarnation of project ${targetProjectKey}. Refusing to use permissions after project-key reuse.`,
		"validation_failed",
		"Capture a fresh permissions snapshot from the current project. Do not restore access-control data from the replaced project.",
		{
			projectKey: targetProjectKey,
			snapshotProjectIncarnationHash: snapshot.projectIncarnationHash,
			currentProjectIncarnationHash,
		},
	);
}

export function appPermissionsVerificationError(
	projectKey: string,
	hashes: { beforeHash: string; desiredHash: string; verifiedHash: string; },
): UsageError {
	return new UsageError(
		`Permission restore verification failed for project ${projectKey}: expected hash ${hashes.desiredHash} after the update but DSS returned ${hashes.verifiedHash}.`,
		"validation_failed",
		"Re-read the live permissions with `dss app permissions-diff` before retrying; DSS may have rejected or rewritten part of the payload.",
		{ projectKey, ...hashes, },
	);
}

function differenceStatus(backup: unknown, current: unknown,): AppPermissionsDifferenceStatus {
	if (backup === undefined) return "added";
	if (current === undefined) return "removed";
	return "changed";
}

function pushDifference(
	out: AppPermissionsDifference[],
	path: string,
	backup: unknown,
	current: unknown,
): void {
	out.push({
		path,
		status: differenceStatus(backup, current,),
		...(backup === undefined ? {} : { backup, }),
		...(current === undefined ? {} : { current, }),
	},);
}

function collectDifferences(
	path: string,
	backup: unknown,
	current: unknown,
	out: AppPermissionsDifference[],
): void {
	if (stableJson(backup,) === stableJson(current,)) return;
	const backupRecord = asRecord(backup,);
	const currentRecord = asRecord(current,);
	if (backupRecord && currentRecord) {
		const keys = [...new Set([...Object.keys(backupRecord,), ...Object.keys(currentRecord,),],),]
			.sort(compareStrings,);
		for (const key of keys) {
			collectDifferences(
				path ? `${path}.${key}` : key,
				backupRecord[key],
				currentRecord[key],
				out,
			);
		}
		return;
	}
	if (Array.isArray(backup,) && Array.isArray(current,)) {
		const length = Math.max(backup.length, current.length,);
		for (let index = 0; index < length; index += 1) {
			collectDifferences(`${path}[${String(index,)}]`, backup[index], current[index], out,);
		}
		return;
	}
	pushDifference(out, path || "(root)", backup, current,);
}

/**
 * Deterministic, path-addressed differences between a snapshot payload and live
 * permissions. Paths are sorted so repeated runs emit byte-identical output.
 */
export function diffAppPermissions(backup: unknown, current: unknown,): AppPermissionsDiff {
	const differences: AppPermissionsDifference[] = [];
	collectDifferences("", backup, current, differences,);
	differences.sort((a, b,) => compareStrings(a.path, b.path,),);
	return { changed: differences.length > 0, differences, };
}
