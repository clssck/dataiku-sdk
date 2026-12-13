import type { DataikuClient, } from "../client.js";

export type CommandHandler = (
	client: DataikuClient,
	args: string[],
	flags: Record<string, string | boolean>,
	/** Values to redact from diagnostics, resolved once alongside the client, not from step flags. */
	secrets?: readonly string[],
) => Promise<unknown>;

export type LocalCommandHandler = (
	args: string[],
	flags: Record<string, string | boolean>,
) => Promise<unknown>;

export interface CommandPayloadSchema {
	stdin?: boolean;
	dataFlag?: boolean;
	dataFileFlag?: boolean;
	contentType?: "application/json" | "text/plain";
	jsonShape?: "object" | "array";
	/** Precise JSON Schema of the payload, published as the contract's `schemas.input`. */
	jsonSchema?: Record<string, unknown>;
}

export interface CommandFlagChoice {
	oneOf: string[][];
}

export interface CommandRegistryOverride {
	requiredFlags?: string[];
	requiredOneOf?: CommandFlagChoice[];
	optionalFlags?: string[];
	payloadSchema?: CommandPayloadSchema;
	examplePayload?: unknown;
	cleanupCommand?: string;
}

export interface CommandMeta extends CommandRegistryOverride {
	handler: CommandHandler;
	localHandler?: LocalCommandHandler;
	/**
	 * Pure, DSS-free argument validation run before credentials are resolved,
	 * so a bad flag value is reported as its own usage error even when no
	 * credentials are configured, instead of being masked by a missing-URL error.
	 */
	validate?: (args: string[], flags: Record<string, string | boolean>,) => void;
	/** Rendered from the command's syntax tree in `src/cli/command-syntax.json`; never hand-written. */
	usage: string;
	description?: string;
	examples?: string[];
}

/** A command as authored: its usage line comes from `src/cli/command-syntax.json` (see `withUsage`). */
export type CommandDefinition = Omit<CommandMeta, "usage">;
