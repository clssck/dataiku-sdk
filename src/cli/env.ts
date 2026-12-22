import * as fs from "node:fs";
import { resolve, } from "node:path";

const projectEnvVars = new Set<string>();
const installEnvVars = new Set<string>();

export type EnvFileProvenance = "project" | "install";

/**
 * Provenance of an environment variable injected by loadEnvFile:
 * - "project": set from the invocation directory's `.env` (working tree, untrusted)
 * - "install": set from the CLI install/root directory's `.env` (shipped defaults)
 * Native environment variables (present before loadEnvFile runs) are not
 * recorded here and resolve to their default source.
 */
export function envFileProvenance(name: string,): EnvFileProvenance | undefined {
	if (projectEnvVars.has(name,)) return "project";
	if (installEnvVars.has(name,)) return "install";
	return undefined;
}

export function dataikuEnvironmentEnabled(): boolean {
	return process.env.DATAIKU_DISABLE_ENV !== "1";
}

/** DATAIKU_PROJECT_KEY from the environment, unless `DATAIKU_DISABLE_ENV=1`. */
export function ambientProjectKey(): string | undefined {
	return dataikuEnvironmentEnabled() ? process.env.DATAIKU_PROJECT_KEY : undefined;
}

export type StdoutJsonMode = "wrapped" | "pretty" | "compact";

/**
 * Layout of stdout JSON, from `DSS_PRETTY` in the process environment only (never
 * a `.env` file):
 * - unset or any other value: "wrapped", compact JSON line-wrapped so no line
 *   exceeds the byte budget agent shells cut at (omp at 768 bytes);
 * - `1`: "pretty", 2-space indented;
 * - `0`: "compact", always one physical line.
 */
export function stdoutJsonMode(): StdoutJsonMode {
	const value = process.env.DSS_PRETTY;
	if (value === "1") return "pretty";
	if (value === "0") return "compact";
	return "wrapped";
}

const allowedEnvKeys = new Set<string>(["NODE_EXTRA_CA_CERTS", "NODE_TLS_REJECT_UNAUTHORIZED",],);

/** Keep startup parsing bounded well below typical process environment limits. */
const MAX_ENV_FILE_BYTES = 64 * 1024;

const noFollowFlag = fs.constants.O_NOFOLLOW;
const nonBlockFlag = fs.constants.O_NONBLOCK;
const ENV_FILE_OPEN_FLAGS = typeof noFollowFlag === "number" && noFollowFlag !== 0
	&& typeof nonBlockFlag === "number" && nonBlockFlag !== 0
	? fs.constants.O_RDONLY | noFollowFlag | nonBlockFlag
	: undefined;

/**
 * Read a small regular file without following a workspace-controlled link.
 * Unsupported platforms fail closed instead of falling back to a racy open.
 */
function readEnvFile(path: string,): string | undefined {
	if (ENV_FILE_OPEN_FLAGS === undefined) return undefined;
	let fd: number | undefined;
	try {
		// Reject known links, devices, pipes, directories, and oversized files before
		// opening. The descriptor checks below repeat the controls after any path race.
		const pathStats = fs.lstatSync(path,);
		if (!pathStats.isFile() || pathStats.size > MAX_ENV_FILE_BYTES) return undefined;

		fd = fs.openSync(path, ENV_FILE_OPEN_FLAGS,);
		const fileStats = fs.fstatSync(fd,);
		if (!fileStats.isFile() || fileStats.size > MAX_ENV_FILE_BYTES) return undefined;

		// One extra byte detects a file that grows after fstat without ever allocating
		// or decoding attacker-controlled input beyond the configured bound.
		const bytes = Buffer.alloc(MAX_ENV_FILE_BYTES + 1,);
		let length = 0;
		while (length < bytes.length) {
			const read = fs.readSync(fd, bytes, length, bytes.length - length, length,);
			if (read === 0) break;
			length += read;
		}
		if (length > MAX_ENV_FILE_BYTES) return undefined;
		return bytes.toString("utf-8", 0, length,);
	} catch {
		return undefined;
	} finally {
		if (fd !== undefined) {
			try {
				fs.closeSync(fd,);
			} catch {
				// Preserve the loader's existing best-effort behavior on filesystem errors.
			}
		}
	}
}

/**
 * `.env` files are untrusted input: only the CLI's own `DATAIKU_*` variables and
 * Node's TLS trust knobs are read. Every other key is ignored silently, so a
 * project working tree cannot redirect the CLI (for example by smuggling in
 * `DSS_CONFIG_DIR` and sending saved credentials elsewhere).
 */
function isAllowedEnvKey(key: string,): boolean {
	return key.startsWith("DATAIKU_",) || allowedEnvKeys.has(key,);
}

export function loadEnvFile(): void {
	if (!dataikuEnvironmentEnabled()) return;
	// The invocation cwd takes precedence over the CLI install/root directory, so a
	// project-local .env where `dss` is invoked overrides defaults shipped beside the
	// CLI. First writer wins below, so cwd must be listed first.
	const dirs = [
		process.cwd(),
		resolve(import.meta.dir, "..", "..",),
	];
	for (const [index, dir,] of dirs.entries()) {
		try {
			const content = readEnvFile(resolve(dir, ".env",),);
			if (content === undefined) continue;
			for (const line of content.split("\n",)) {
				const trimmed = line.trim();
				if (!trimmed || trimmed.startsWith("#",)) continue;
				const eq = trimmed.indexOf("=",);
				if (eq === -1) continue;
				const key = trimmed.slice(0, eq,).trim();
				const val = trimmed.slice(eq + 1,).trim().replace(/^['"]|['"]$/g, "",);
				// A variable set in the environment, even to "", wins over .env ("" clears it).
				if (isAllowedEnvKey(key,) && process.env[key] === undefined) {
					process.env[key] = val;
					(index === 0 ? projectEnvVars : installEnvVars).add(key,);
				}
			}
		} catch {
			// no .env file — fine
		}
	}
}
