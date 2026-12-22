import { afterEach, beforeEach, describe, expect, it, } from "bun:test";
import { mkdtemp, rm, writeFile, } from "node:fs/promises";
import { tmpdir, } from "node:os";
import { join, } from "node:path";
import { crc32, } from "node:zlib";
import { ClientValidationError, } from "../src/errors.js";
import {
	assertImportableProjectArchive,
	inspectProjectArchive,
	PROJECT_ARCHIVE_DEFAULT_LIMITS,
} from "../src/utils/project-archive.js";

// ---------------------------------------------------------------------------
// In-memory ZIP builder: store-method entries with data-descriptor records
// (general-purpose bit 3), so the utility's manual CRC-32 path is exercised.
// ---------------------------------------------------------------------------

interface TestMember {
	name: string;
	data: Uint8Array;
	crc?: number;
	size?: number;
	/**
	 * Declared compressed size written to the central-directory record. The
	 * stored bytes still match `data`; the declaration can lie, exactly like
	 * a crafted archive, to exercise the declared-size safety budgets.
	 */
	compressedSize?: number;
}

function u16le(value: number,): Uint8Array {
	const out = new Uint8Array(2,);
	new DataView(out.buffer,).setUint16(0, value, true,);
	return out;
}

function u32le(value: number,): Uint8Array {
	const out = new Uint8Array(4,);
	new DataView(out.buffer,).setUint32(0, value >>> 0, true,);
	return out;
}

function concatBytes(...parts: Uint8Array[]): Uint8Array {
	const total = parts.reduce((sum, part,) => sum + part.length, 0,);
	const out = new Uint8Array(total,);
	let offset = 0;
	for (const part of parts) {
		out.set(part, offset,);
		offset += part.length;
	}
	return out;
}

function encodeUtf8(text: string,): Uint8Array {
	return new TextEncoder().encode(text,);
}

const SIG_LOCAL = 0x04034b50;
const SIG_CENTRAL = 0x02014b50;
const SIG_DATA_DESCRIPTOR = 0x08074b50;
const SIG_EOCD = 0x06054b50;
const FLAG_DATA_DESCRIPTOR = 0x0008;

function buildZip(members: TestMember[],): Uint8Array {
	const locals: Uint8Array[] = [];
	const centrals: Uint8Array[] = [];
	let offset = 0;
	for (const member of members) {
		const name = encodeUtf8(member.name,);
		const declaredCrc = member.crc ?? crc32(member.data,);
		const declaredSize = member.size ?? member.data.length;
		const declaredCompressed = member.compressedSize ?? member.data.length;
		locals.push(
			concatBytes(
				u32le(SIG_LOCAL,),
				u16le(20,), // version needed
				u16le(FLAG_DATA_DESCRIPTOR,),
				u16le(0,), // method: store
				u16le(0,), // mod time
				u16le(0,), // mod date
				u32le(0,), // crc unknown until descriptor
				u32le(0,), // compressed size unknown
				u32le(0,), // uncompressed size unknown
				u16le(name.length,),
				u16le(0,), // extra length
				name,
				member.data,
				u32le(SIG_DATA_DESCRIPTOR,),
				u32le(declaredCrc >>> 0,),
				u32le(member.data.length,),
				u32le(declaredSize >>> 0,),
			),
		);
		centrals.push(
			concatBytes(
				u32le(SIG_CENTRAL,),
				u16le(20,), // version made by
				u16le(20,), // version needed
				u16le(FLAG_DATA_DESCRIPTOR,),
				u16le(0,), // method: store
				u16le(0,), // mod time
				u16le(0,), // mod date
				u32le(declaredCrc >>> 0,),
				u32le(declaredCompressed,),
				u32le(declaredSize >>> 0,),
				u16le(name.length,),
				u16le(0,), // extra length
				u16le(0,), // comment length
				u16le(0,), // disk start
				u16le(0,), // internal attributes
				u32le(0,), // external attributes
				u32le(offset,),
				name,
			),
		);
		offset += locals[locals.length - 1].length;
	}
	const central = concatBytes(...centrals,);
	return concatBytes(
		...locals,
		central,
		concatBytes(
			u32le(SIG_EOCD,),
			u16le(0,),
			u16le(0,),
			u16le(members.length,),
			u16le(members.length,),
			u32le(central.length,),
			u32le(offset,),
			u16le(0,),
		),
	);
}

// ---------------------------------------------------------------------------
// Fixture helpers
// ---------------------------------------------------------------------------

function manifestJson(overrides: Record<string, unknown> = {},): Uint8Array {
	return encodeUtf8(JSON.stringify({
		manifestVersion: 3,
		originalProjectKey: "TEST_PROJECT",
		actualContent: { includedDatasets: [], },
		exportedWithOptions: {},
		...overrides,
	},),);
}

const VALID_MEMBERS: TestMember[] = [
	{
		name: "export-manifest.json",
		data: manifestJson({
			actualContent: {
				includedDatasets: [
					{ name: "ds_one", size: 4, type: "S3", usedTransferMethod: "DATA_BUNDLE", },
					{ name: "ds_two", size: 3, type: "UploadedFiles", usedTransferMethod: "UPLOAD", },
				],
			},
		},),
	},
	{ name: "project_config/datasets/ds_one.json", data: encodeUtf8("{}",), },
	{ name: "project_config/datasets/ds_two.json", data: encodeUtf8("{}",), },
	{
		name: "project_config/recipes/r1.json",
		data: encodeUtf8(
			JSON.stringify({
				inputs: { main: { items: [{ deps: [], ref: "ds_one", },], }, },
				outputs: { main: { items: [{ ref: "ds_two", },], }, },
			},),
		),
	},
	{ name: "project_config/recipes/r1.grouping", data: encodeUtf8("# payload",), },
	{ name: "any_datasets_data/ds_one/out-s0.csv", data: encodeUtf8("a,b\n1,2\n",), },
	{ name: "uploads/ds_two/input.csv", data: encodeUtf8("x\n",), },
];

let tempDir = "";

beforeEach(async () => {
	tempDir = await mkdtemp(join(tmpdir(), "project-archive-test-",),);
},);

afterEach(async () => {
	await rm(tempDir, { recursive: true, force: true, },);
},);

async function writeZip(members: TestMember[], name = "project.zip",): Promise<string> {
	const filePath = join(tempDir, name,);
	await writeFile(filePath, buildZip(members,),);
	return filePath;
}

function issueCodes(report: Awaited<ReturnType<typeof inspectProjectArchive>>,): string[] {
	return report.issues.map((issue,) => issue.code,);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe("inspectProjectArchive", () => {
	it("uses bounded automatic decompression budgets", () => {
		expect(PROJECT_ARCHIVE_DEFAULT_LIMITS,).toEqual({
			maxMembers: 100_000,
			maxCompressedBytesPerMember: 16 * 1024 * 1024,
			maxExpandedBytesPerMember: 16 * 1024 * 1024,
			maxCompressionRatio: 100,
			maxTotalExpandedBytes: 64 * 1024 * 1024,
		},);
	});

	it("reports a complete valid archive with projects and members", async () => {
		const filePath = await writeZip(VALID_MEMBERS,);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(true,);
		expect(report.sizeBytes,).toBeGreaterThan(0,);
		expect(report.memberCount,).toBe(VALID_MEMBERS.length,);
		expect(report.sourceProjectKey,).toBe("TEST_PROJECT",);
		expect(report.issues,).toEqual([],);
	});

	it("assertImportableProjectArchive returns the report for a valid archive", async () => {
		const filePath = await writeZip(VALID_MEMBERS,);
		const report = await assertImportableProjectArchive(filePath,);
		expect(report.valid,).toBe(true,);
	});

	it("flags a member whose declared CRC does not match its data", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "project_config/datasets/ds_one.json",
				data: encodeUtf8('{"name":"ds_one"}',),
				crc: 0xdeadbeef,
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("member_crc_mismatch",);
		const crcIssue = report.issues.find((issue,) => issue.code === "member_crc_mismatch",);
		expect(crcIssue?.member,).toBe("project_config/datasets/ds_one.json",);
		expect(crcIssue?.message,).toContain("CRC-32",);
		await expect(assertImportableProjectArchive(filePath,),).rejects.toThrow(
			ClientValidationError,
		);
		await expect(assertImportableProjectArchive(filePath,),).rejects.toMatchObject({
			code: "validation_failed",
		},);
	});

	it("flags members whose declared size does not match their data", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "project_config/datasets/wide.json",
				data: encodeUtf8('{"wide":true}',),
				size: 500,
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("member_size_mismatch",);
	});

	it("does not inflate non-inspection members unless full verification is requested", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "other/payload.bin",
				data: new Uint8Array(64 * 1024,).fill(0x61,),
				size: 4 * 1024 * 1024,
			},
		],);

		const automatic = await inspectProjectArchive(filePath,);
		expect(automatic.valid,).toBe(true,);
		expect(automatic.issues,).toEqual([],);

		const fullVerification = await inspectProjectArchive(filePath, { verifyAllMembers: true, },);
		expect(fullVerification.valid,).toBe(false,);
		expect(issueCodes(fullVerification,),).toContain("member_size_mismatch",);
	});

	it("keeps large non-inspection payloads importable without inflating them", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "other/large.bin", data: new Uint8Array(17 * 1024 * 1024,), },
		],);

		const report = await inspectProjectArchive(filePath,);
		expect(report.valid,).toBe(true,);
		expect(report.issues,).toEqual([],);
	});

	it("flags duplicate central-directory member names", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "project_config/datasets/dup.json", data: encodeUtf8("{a:1}",), },
			{ name: "project_config/datasets/dup.json", data: encodeUtf8("{b:2}",), },
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(report.memberCount,).toBe(3,);
		const dupIssue = report.issues.find((issue,) => issue.code === "duplicate_member_name",);
		expect(dupIssue?.member,).toBe("project_config/datasets/dup.json",);
		expect(dupIssue?.message,).toContain("2 times",);
	});

	it("flags unsafe member paths without extracting them", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "../escape.txt", data: encodeUtf8("evil",), },
			{ name: "/abs/escape.txt", data: encodeUtf8("evil",), },
			{ name: "sub/../../escape.txt", data: encodeUtf8("evil",), },
			{ name: "win\\..\\escape.txt", data: encodeUtf8("evil",), },
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		const paths = report.issues
			.filter((issue,) => issue.code === "unsafe_member_path",)
			.map((issue,) => issue.member,);
		expect(paths,).toEqual([
			"../escape.txt",
			"/abs/escape.txt",
			"sub/../../escape.txt",
			"win\\..\\escape.txt",
		],);
	});

	it("flags an archive without export-manifest.json", async () => {
		const filePath = await writeZip([
			{ name: "project_config/tags.json", data: encodeUtf8("{}",), },
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("manifest_missing",);
	});

	it("flags a manifest that is not valid JSON", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: encodeUtf8("not json{",), },
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("manifest_invalid_json",);
	});

	it("flags a manifest without a source project key", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson({ originalProjectKey: undefined, },), },
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("manifest_project_key_missing",);
		expect(report.sourceProjectKey,).toBeUndefined();
	});

	it("rejects empty and non-regular archive paths", async () => {
		const emptyPath = join(tempDir, "empty.zip",);
		await writeFile(emptyPath, new Uint8Array(0,),);
		const emptyReport = await inspectProjectArchive(emptyPath,);
		expect(emptyReport.valid,).toBe(false,);
		expect(issueCodes(emptyReport,),).toContain("archive_empty",);

		const dirReport = await inspectProjectArchive(tempDir,);
		expect(dirReport.valid,).toBe(false,);
		expect(issueCodes(dirReport,),).toContain("archive_not_regular_file",);

		const missingReport = await inspectProjectArchive(join(tempDir, "missing.zip",),);
		expect(missingReport.valid,).toBe(false,);
		expect(issueCodes(missingReport,),).toContain("archive_not_regular_file",);
	});

	it("flags dangling recipe dataset references", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "project_config/datasets/existing.json", data: encodeUtf8("{}",), },
			{
				name: "project_config/recipes/produce.json",
				data: encodeUtf8(
					JSON.stringify({
						inputs: { left: { items: [{ ref: "existing", },], }, },
						outputs: { main: { items: [{ ref: "vanished", },], }, },
					},),
				),
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("dataset_reference_unresolved",);
		const refIssue = report.issues.find(
			(issue,) => issue.code === "dataset_reference_unresolved",
		);
		expect(refIssue?.member,).toBe("project_config/recipes/produce.json",);
		expect(refIssue?.message,).toContain("vanished",);
	});

	it("does not treat managed-folder, model or streaming refs as dangling datasets", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "project_config/recipes/flow.json",
				data: encodeUtf8(
					JSON.stringify({
						inputs: {
							main: {
								items: [
									{ type: "MANAGED_FOLDER", ref: "folder_one", },
									{ objectType: "SAVED_MODEL", ref: "model_one", },
									{ kind: "STREAMING_ENDPOINT", ref: "stream_one", },
									{ type: "MODEL_EVALUATION_STORE", ref: "eval_one", },
								],
							},
							folders: {
								type: "MANAGED_FOLDER",
								items: [{ ref: "channel_folder", },],
							},
						},
						outputs: {
							main: {
								items: [{ type: "MANAGED_FOLDER", ref: "folder_out", },],
							},
						},
					},),
				),
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(true,);
		expect(report.issues,).toEqual([],);
		await expect(assertImportableProjectArchive(filePath,),).resolves.toMatchObject({
			valid: true,
		},);
	});

	it("does not treat project-qualified refs as dangling datasets", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "project_config/recipes/port.json",
				data: encodeUtf8(
					JSON.stringify({
						inputs: {
							main: {
								items: [{ ref: "OTHER_PROJECT.ds_missing", },],
							},
						},
						outputs: {
							main: {
								items: [{ ref: "TEST_PROJECT.ds_present", },],
							},
						},
					},),
				),
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(true,);
		expect(issueCodes(report,),).not.toContain("dataset_reference_unresolved",);
	});

	it("accepts untyped refs resolved by a local non-dataset definition", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "project_config/managed_folders/folder_one.json", data: encodeUtf8("{}",), },
			{
				name: "project_config/recipes/flow.json",
				data: encodeUtf8(
					JSON.stringify({
						inputs: {
							main: {
								items: [{ ref: "folder_one", },],
							},
						},
					},),
				),
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(true,);
		expect(issueCodes(report,),).not.toContain("dataset_reference_unresolved",);
	});

	it("stops buffering members whose declared size hides unlimited actual bytes", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "project_config/tags.json",
				data: new Uint8Array(2 * 1024 * 1024,).fill(0x61,),
				size: 10,
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("member_size_limit_exceeded",);
		expect(issueCodes(report,),).toContain("member_size_mismatch",);
		expect(issueCodes(report,),).not.toContain("member_crc_mismatch",);
		const overflow = report.issues.find(
			(issue,) => issue.code === "member_size_limit_exceeded",
		);
		expect(overflow?.member,).toBe("project_config/tags.json",);
	});

	it("reports runtime overflow even when the manifest declares a small size", async () => {
		const filePath = await writeZip([
			{
				name: "export-manifest.json",
				data: concatBytes(manifestJson(), new Uint8Array(17 * 1024 * 1024,),),
				size: 100,
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("member_size_limit_exceeded",);
		expect(issueCodes(report,),).toContain("member_size_mismatch",);
		expect(issueCodes(report,),).not.toContain("manifest_too_large",);
	});

	it("flags orphaned bundled-data roots and recipe payloads", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "any_datasets_data/ghost/out-s0.csv", data: encodeUtf8("a,b\n1,2\n",), },
			{ name: "project_config/recipes/orphaned.shaker", data: encodeUtf8("# payload",), },
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		const orphans = report.issues
			.filter((issue,) => issue.code === "orphan_member",)
			.map((issue,) => issue.member,);
		expect(orphans,).toEqual([
			"any_datasets_data/ghost",
			"project_config/recipes/orphaned.shaker",
		],);
	});

	it("accepts bundled data anchored by the manifest even without definitions", async () => {
		const filePath = await writeZip([
			{
				name: "export-manifest.json",
				data: manifestJson({
					actualContent: {
						includedDatasets: [
							{ name: "bundled_only", size: 4, type: "S3", usedTransferMethod: "DATA_BUNDLE", },
						],
					},
				},),
			},
			{ name: "any_datasets_data/bundled_only/out-s0.csv", data: encodeUtf8("a,b\n1,2\n",), },
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(true,);
		expect(report.issues,).toEqual([],);
	});

	it("reports identity, history and machine-specific residue only as redacted warnings", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "project_config/datasets/contacted.json",
				data: encodeUtf8(JSON.stringify({
					apiKey: "sk-live-1234567890abcdef1234",
					owner: "diku@example.info",
					email: "diku@example.info",
					createdBy: "sam@example.info",
					localDir: "/Users/diku/secret/lab",
				},),),
			},
		],);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(true,);
		const residueIssues = report.issues.filter((issue,) => issue.code === "identity_residue",);
		expect(residueIssues,).toHaveLength(1,);
		expect(residueIssues[0].member,).toBe("project_config/datasets/contacted.json",);
		const serialized = JSON.stringify(report.issues,);
		expect(serialized,).not.toContain("sk-live-1234567890abcdef1234",);
		expect(serialized,).not.toContain("diku@example.info",);
		expect(serialized,).not.toContain("secret/lab",);
		expect(serialized,).not.toContain("sam@example.info",);
		expect(residueIssues[0].message,).toMatch(/residue pattern/,);
		expect(residueIssues[0].message,).toMatch(/credential-like/,);
		expect(residueIssues[0].message,).toMatch(/email-like/,);
		expect(residueIssues[0].message,).toMatch(/local-path-like/,);
		expect(residueIssues[0].message,).toMatch(/identity metadata field-like/,);
	});

	describe("structural credential detection", () => {
		const SECRETS = [
			"sk-live-ARRAYSECRET0001",
			"pairsecret-0002",
			"dhl-object-secret!3",
			"db-pw-0004",
			"dhl-list-secret-5",
			"webapp-nested-key-6",
		];

		function fixture(): Promise<string> {
			return writeZip([
				{ name: "export-manifest.json", data: manifestJson(), },
				{
					name: "project_config/apikeys.json",
					data: encodeUtf8(JSON.stringify([
						{ id: "k1", label: "primary", key: SECRETS[0], },
						{ name: "DHL", key: SECRETS[1], },
					],),),
				},
				{
					name: "project_config/variables.json",
					data: encodeUtf8(JSON.stringify({
						standard: { DHL_API_KEY: SECRETS[2], PAGE_SIZE: "50", },
						local: { DB_PASSWORD: SECRETS[3], },
					},),),
				},
				{
					name: "project_config/extra/vars-list.json",
					data: encodeUtf8(JSON.stringify({
						variables: [
							{ name: "DHL_API_KEY", value: SECRETS[4], },
							{ name: "REGION", value: "eu", },
						],
					},),),
				},
				{
					name: "project_config/web_apps/app1.json",
					data: encodeUtf8(JSON.stringify({
						name: "app1",
						config: { settings: { service: { apiKey: SECRETS[5], }, }, },
					},),),
				},
			],);
		}

		it("builds an inventory of member paths and key paths without values", async () => {
			const report = await inspectProjectArchive(await fixture(),);

			expect(report.valid,).toBe(true,);
			const inventory = report.credentialFindings.map((finding,) => ({
				member: finding.member,
				rule: finding.rule,
				keyPath: finding.keyPath,
				field: finding.field,
			}),);
			expect(inventory,).toEqual([
				{
					member: "project_config/apikeys.json",
					rule: "member_name",
					keyPath: undefined,
					field: undefined,
				},
				{
					member: "project_config/extra/vars-list.json",
					rule: "list_variable",
					keyPath: "$.variables[0]",
					field: "DHL_API_KEY",
				},
				{
					member: "project_config/variables.json",
					rule: "json_key",
					keyPath: "$.local.DB_PASSWORD",
					field: "DB_PASSWORD",
				},
				{
					member: "project_config/variables.json",
					rule: "json_key",
					keyPath: "$.standard.DHL_API_KEY",
					field: "DHL_API_KEY",
				},
				{
					member: "project_config/web_apps/app1.json",
					rule: "json_key",
					keyPath: "$.config.settings.service.apiKey",
					field: "apiKey",
				},
			],);
			const warnings = report.issues.filter((issue,) => issue.code === "credential_structure",);
			expect(warnings.map((issue,) => issue.member,),).toEqual([
				"project_config/apikeys.json",
				"project_config/extra/vars-list.json",
				"project_config/variables.json",
				"project_config/web_apps/app1.json",
			],);
			expect(warnings.every((issue,) => issue.severity === "warning",),).toBe(true,);
			const serialized = JSON.stringify(report,);
			for (const secret of SECRETS) expect(serialized,).not.toContain(secret,);
		});

		it("flags a non-empty apikeys.json by member name even when its shape has no credential keys", async () => {
			const filePath = await writeZip([
				{ name: "export-manifest.json", data: manifestJson(), },
				{
					name: "project_config/apikeys.json",
					data: encodeUtf8(JSON.stringify([{ name: "DHL", key: "pairsecret-0002", },],),),
				},
			],);
			const report = await inspectProjectArchive(filePath,);

			expect(report.credentialFindings,).toEqual([
				{ member: "project_config/apikeys.json", rule: "member_name", },
			],);
			expect(JSON.stringify(report,),).not.toContain("pairsecret-0002",);
		});

		it("does not flag empty credential stores, benign key fields or secret references", async () => {
			const filePath = await writeZip([
				{ name: "export-manifest.json", data: manifestJson(), },
				{ name: "project_config/apikeys.json", data: encodeUtf8("[]",), },
				{
					name: "project_config/secrets.json",
					data: encodeUtf8('{"items": [{"name": "", "value": ""}]}',),
				},
				{
					name: "project_config/web_apps/benign.json",
					data: encodeUtf8(JSON.stringify({
						keyColumn: "customer_id",
						primaryKey: "id",
						sortKey: "created_at",
						tokenizer: "whitespace",
						author: "analytics-team",
						authType: "BASIC",
						tokenType: "bearer",
						secretName: "vault/entry",
						apiKey: "",
						apiKeyRef: "${DHL_API_KEY}",
						password: "${DB_PASSWORD}",
						variables: [{ name: "REGION", value: "eu", },],
					},),),
				},
			],);
			const report = await inspectProjectArchive(filePath,);

			expect(report.valid,).toBe(true,);
			expect(report.credentialFindings,).toEqual([],);
			expect(issueCodes(report,),).not.toContain("credential_structure",);
		});

		it("emits a visible residue_scan_skipped warning for members over the scan cap", async () => {
			const filePath = await writeZip([
				{ name: "export-manifest.json", data: manifestJson(), },
				{
					name: "project_config/variables.json",
					data: concatBytes(
						encodeUtf8('{"standard":{"DHL_API_KEY":"oversized-secret-7"}}',),
						new Uint8Array(1024 * 1024 + 16,).fill(0x20,),
					),
				},
			],);
			const report = await inspectProjectArchive(filePath,);

			expect(report.valid,).toBe(true,);
			const skipped = report.issues.filter((issue,) => issue.code === "residue_scan_skipped",);
			expect(skipped.map((issue,) => issue.member,),).toEqual(["project_config/variables.json",],);
			expect(skipped[0].severity,).toBe("warning",);
			expect(JSON.stringify(report,),).not.toContain("oversized-secret-7",);
		});

		it("emits residue_scan_skipped when the actual bytes exceed a declared small size", async () => {
			const filePath = await writeZip([
				{ name: "export-manifest.json", data: manifestJson(), },
				{
					name: "project_config/tags.json",
					data: new Uint8Array(2 * 1024 * 1024,).fill(0x61,),
					size: 10,
				},
			],);
			const report = await inspectProjectArchive(filePath,);

			expect(issueCodes(report,),).toContain("residue_scan_skipped",);
		});

		it("does not warn about scan skips for members outside the scan prefixes", async () => {
			const filePath = await writeZip([
				{ name: "export-manifest.json", data: manifestJson(), },
				{ name: "other/large.bin", data: new Uint8Array(1024 * 1024 + 16,).fill(0x61,), },
			],);
			const report = await inspectProjectArchive(filePath,);

			expect(issueCodes(report,),).not.toContain("residue_scan_skipped",);
		});
	});

	it("produces deterministic sorted issues across repeated inspections", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "project_config/datasets/dup.json", data: encodeUtf8("{}",), },
			{ name: "project_config/datasets/dup.json", data: encodeUtf8("{}",), },
			{ name: "../escape.txt", data: encodeUtf8("evil",), },
			{
				name: "project_config/datasets/corrupt.json",
				data: encodeUtf8("{}",),
				crc: 0x12345678,
			},
		],);
		const first = await inspectProjectArchive(filePath,);
		const second = await inspectProjectArchive(filePath,);

		expect(first.issues,).toEqual(second.issues,);
		expect(first.issues,).toHaveLength(3,);
		expect(first.issues.map((issue,) => issue.code,),).toEqual([
			"duplicate_member_name",
			"member_crc_mismatch",
			"unsafe_member_path",
		],);
	});

	it("rejects oversized manifests without streaming their contents", async () => {
		const members: TestMember[] = [
			{
				name: "export-manifest.json",
				data: concatBytes(manifestJson(), new Uint8Array(17 * 1024 * 1024,),),
				size: 17 * 1024 * 1024 + 30,
				crc: 0xdeadbeef,
			},
		];
		const filePath = await writeZip(members,);
		const report = await inspectProjectArchive(filePath,);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("manifest_too_large",);
		expect(issueCodes(report,),).not.toContain("member_crc_mismatch",);
	});

	it("aborts a member stream when the per-member expanded budget is exceeded", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "project_config/tags.json", data: new Uint8Array(64 * 1024,).fill(0x61,), },
			{
				name: "project_config/datasets/bad.json",
				data: encodeUtf8("{}",),
				crc: 0xdeadbeef,
			},
		],);
		const report = await inspectProjectArchive(filePath, {
			maxExpandedBytesPerMember: 1024,
		},);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("member_inflation_limit_exceeded",);
		const overflow = report.issues.find(
			(issue,) => issue.code === "member_inflation_limit_exceeded",
		);
		expect(overflow?.member,).toBe("project_config/tags.json",);
		// The destroyed partial stream must not produce CRC/size false alarms:
		// the only CRC issue belongs to the later bad.json member, which also
		// proves traversal continues after a per-member abort.
		expect(issueCodes(report,),).not.toContain("member_size_mismatch",);
		const crcIssue = report.issues.find(
			(issue,) => issue.code === "member_crc_mismatch",
		);
		expect(crcIssue?.member,).toBe("project_config/datasets/bad.json",);
		await expect(
			assertImportableProjectArchive(filePath, { maxExpandedBytesPerMember: 1024, },),
		).rejects.toThrow(ClientValidationError,);
	});

	it("stops inspecting further members once the aggregate expanded budget is exceeded", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "project_config/tags.json", data: new Uint8Array(8 * 1024,).fill(0x61,), },
			{
				name: "project_config/datasets/bad.json",
				data: encodeUtf8("{}",),
				crc: 0xdeadbeef,
			},
		],);
		const report = await inspectProjectArchive(filePath, {
			maxExpandedBytesPerMember: 1024 * 1024,
			maxTotalExpandedBytes: 4096,
		},);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("aggregate_inflation_limit_exceeded",);
		// The member that crossed the aggregate budget is aborted without a
		// size/CRC false alarm, and later members are never streamed.
		expect(issueCodes(report,),).not.toContain("member_crc_mismatch",);
		expect(issueCodes(report,),).not.toContain("member_size_mismatch",);
		// No manifest/graph conclusions are drawn from a partial inspection.
		expect(issueCodes(report,),).not.toContain("manifest_missing",);
	});

	it("rejects archives whose member count exceeds the budget without streaming them", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{ name: "project_config/datasets/ds_one.json", data: encodeUtf8("{}",), },
			{ name: "project_config/datasets/ds_two.json", data: encodeUtf8("{}",), },
		],);
		const report = await inspectProjectArchive(filePath, { maxMembers: 2, },);

		expect(report.valid,).toBe(false,);
		expect(report.memberCount,).toBe(3,);
		expect(issueCodes(report,),).toEqual(["member_count_exceeded",],);
	});

	it("skips streaming members whose declared compression ratio exceeds the budget", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "project_config/datasets/bomb.json",
				data: new Uint8Array(64 * 1024,).fill(0x61,),
				compressedSize: 100,
			},
		],);
		const report = await inspectProjectArchive(filePath, { maxCompressionRatio: 100, },);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("member_compression_ratio_exceeded",);
		const ratioIssue = report.issues.find(
			(issue,) => issue.code === "member_compression_ratio_exceeded",
		);
		expect(ratioIssue?.member,).toBe("project_config/datasets/bomb.json",);
		// The member was never streamed, so no integrity false alarms.
		expect(issueCodes(report,),).not.toContain("member_crc_mismatch",);
		expect(issueCodes(report,),).not.toContain("member_size_mismatch",);
		expect(issueCodes(report,),).not.toContain("member_size_limit_exceeded",);
	});

	it("skips streaming members whose declared compressed size exceeds the budget", async () => {
		const filePath = await writeZip([
			{ name: "export-manifest.json", data: manifestJson(), },
			{
				name: "project_config/tags.json",
				data: encodeUtf8("{}",),
				compressedSize: 2 * 1024 * 1024,
			},
		],);
		const report = await inspectProjectArchive(filePath, {
			maxCompressedBytesPerMember: 1024 * 1024,
		},);

		expect(report.valid,).toBe(false,);
		expect(issueCodes(report,),).toContain("member_compressed_size_exceeded",);
		expect(issueCodes(report,),).not.toContain("member_crc_mismatch",);
		expect(issueCodes(report,),).not.toContain("member_size_mismatch",);
	});
});
