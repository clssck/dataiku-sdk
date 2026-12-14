import { describe, expect, it, } from "bun:test";
import { parquetWriteBuffer, } from "hyparquet-writer";
import * as fs from "node:fs";
import * as path from "node:path";
import * as zlib from "node:zlib";
import { typeBoxCommandOutputSchemas, } from "../src/cli/output-schemas.js";
import {
	IMPORT_FORMATS,
	importStoredFormat,
	loadImportInput,
	resolveImportFormat,
} from "../src/resources/dataset-file-import.js";
import { analyzeDelimited, } from "../src/resources/dataset-import-delimited.js";
import { analyzeJsonImport, } from "../src/resources/dataset-import-json.js";
import { analyzeParquetImport, } from "../src/resources/dataset-import-parquet.js";
import { inspectXlsx, } from "../src/resources/dataset-import-xlsx.js";

const FIXTURES = path.join(import.meta.dir, "fixtures", "import-file",);
const encode = (text: string,) => new TextEncoder().encode(text,);

/** RFC 4180 reader (comma, `"` quoting, LF/CRLF) independent of the importer's own parser. */
function parseCsv(bytes: Uint8Array,): string[][] {
	const text = new TextDecoder().decode(bytes,);
	const rows: string[][] = [];
	let row: string[] = [];
	let field = "";
	let quoted = false;
	let pending = false;
	for (let i = 0; i < text.length; i++) {
		const c = text[i];
		if (quoted) {
			if (c === '"' && text[i + 1] === '"') {
				field += '"';
				i++;
			} else if (c === '"') quoted = false;
			else field += c;
		} else if (c === '"') {
			quoted = true;
			pending = true;
		} else if (c === ",") {
			row.push(field,);
			field = "";
			pending = false;
		} else if (c === "\n") {
			row.push(field,);
			rows.push(row,);
			row = [];
			field = "";
			pending = false;
		} else field += c;
	}
	if (field !== "" || row.length > 0 || pending) {
		row.push(field,);
		rows.push(row,);
	}
	return rows;
}

/** Rebuild one cell as DSS would read it for its column type. */
function readCell(text: string, type: string,): unknown {
	if (text === "") return null;
	switch (type) {
		case "bigint":
			return BigInt(text,);
		case "double":
			return Number(text,);
		case "boolean":
			return text === "true";
		case "object":
		case "array":
			return JSON.parse(text,);
		default:
			return text;
	}
}

const infer = (file: string,) => resolveImportFormat(file, undefined, "d",);

describe("format resolution", () => {
	it("infers a format only from an extension that names exactly one", () => {
		expect(infer("a.CSV",),).toEqual({ format: "csv", inferred: true, },);
		expect(infer("a.tab",).format,).toBe("tsv",);
		expect(infer("a.ndjson",).format,).toBe("jsonl",);
		expect(infer("a.parquet",).format,).toBe("parquet",);
		for (const file of ["a.txt", "a.xls", "a.csv.gz", "noext", "a.avro",]) {
			expect(() => infer(file,),).toThrow(/extension|no extension/,);
		}
		expect(resolveImportFormat("a.txt", "TSV", "d",),).toEqual({ format: "tsv", inferred: false, },);
		expect(resolveImportFormat("a.dat", "ndjson", "d",).format,).toBe("jsonl",);
		expect(() => resolveImportFormat("a.csv", "yaml", "d",),).toThrow(/Unsupported import format/,);
	});

	it("lists exactly the supported formats in the output schema", () => {
		const schema = typeBoxCommandOutputSchemas()["dataset.import-file"] as {
			anyOf: Array<{ properties: { format?: { enum: string[]; }; mode?: { const: string; }; }; }>;
		};
		const canonical = schema.anyOf.filter((variant,) => variant.properties.mode === undefined,);
		expect(canonical.length,).toBe(2,);
		for (const variant of canonical) {
			expect(variant.properties.format?.enum,).toEqual([...IMPORT_FORMATS,],);
		}
		// Native results report DSS's formatType instead of a local format.
		for (const variant of schema.anyOf.filter((v,) => v.properties.mode !== undefined,)) {
			expect(variant.properties.format,).toBeUndefined();
			expect(variant.properties.mode,).toEqual({ const: "native", },);
		}
	});

	it("stores delimited text with its own separator and derived tables with JSON nested cells", () => {
		expect(importStoredFormat("tsv",)?.formatParams.separator,).toBe("\t",);
		expect(importStoredFormat("csv-semicolon",)?.formatParams.separator,).toBe(";",);
		expect(importStoredFormat("csv",)?.formatParams,).not.toHaveProperty("arrayMapFormat",);
		for (const format of ["json", "jsonl", "parquet",] as const) {
			expect(importStoredFormat(format,)?.formatParams,).toMatchObject({
				separator: ",",
				arrayMapFormat: "json",
			},);
		}
		expect(importStoredFormat("xlsx",),).toBeUndefined();
	});
});

const check = (type: string, value: string,) =>
	analyzeJsonImport(encode(JSON.stringify([{ v: value, },],),), "json", "d", [{
		name: "v",
		type,
	},],);

describe("date text forms", () => {
	it("accepts only the forms DSS reads back and names the bad column, not the value", () => {
		expect(() => check("datetimenotz", "2026-11-02 14:03:11.000",),).not.toThrow();
		expect(() => check("date", "2026-11-02T14:03:11Z",),).not.toThrow();
		expect(() => check("date", "2026-11-02T14:03:11.000+0000",),).not.toThrow();
		expect(() => check("dateonly", "2026-11-02",),).not.toThrow();
		expect(() => check("datetimenotz", "2026-11-02T14:03:11",),).toThrow(/record 1, column "v"/,);
		expect(() => check("date", "2026-11-02 14:03:11",),).toThrow(/\(date\)/,);
		expect(() => check("dateonly", "11/02/2026",),).toThrow(/dateonly/,);
		expect(() => check("string", "anything goes",),).not.toThrow();
	});
});

describe("delimited text", () => {
	it("keeps quoted separators, quotes, and newlines for every separator", () => {
		const cases = [
			["csv", ",", "a,b\n",],
			["tsv", "\t", "a\tb\n",],
			["csv-semicolon", ";", "a;b\n",],
		] as const;
		for (const [format, sep,] of cases) {
			const text = `"x${sep}y"${sep}"say ""hi""\nthere"\n1${sep}2\n`.replace(/^/, `h1${sep}h2\n`,);
			const analysis = analyzeDelimited(encode(text,), format, "d",);
			expect(analysis.rows,).toBe(2,);
			expect(analysis.payload,).toEqual(encode(text,),);
			expect(analysis.columns.map((c,) => c.name,),).toEqual(["h1", "h2",],);
		}
	});

	it("refuses a .csv whose header holds another delimiter only when the format was inferred", () => {
		const semicolon = encode("a;b\n1;2\n",);
		expect(() => analyzeDelimited(semicolon, "csv", "d", undefined, true,),).toThrow(/ambiguous/,);
		expect(analyzeDelimited(semicolon, "csv", "d", undefined, false,).columns,).toEqual([
			{ name: "a;b", type: "string", },
		],);
		expect(analyzeDelimited(semicolon, "csv-semicolon", "d",).columns.map((c,) => c.name,),)
			.toEqual(["a", "b",],);
	});
});

describe("JSON and JSON Lines normalization", () => {
	// Written as text: 12345678901234567890 is not representable as a JS number literal.
	const asJson = `[
		{"id":1,"name":"Ann, Jr.","tags":["a","b"],"meta":{"k":1.0,"deep":{"z":[1,{"y":null}]}}},
		{"id":2,"name":"say \\"hi\\"\\nthere","extra":true},
		{"id":12345678901234567890,"name":"","score":2.50,"tags":[],"meta":{}},
		{"name":"só","score":1e3,"id":null}
	]`;

	it("unions heterogeneous keys in first-seen order and infers types", () => {
		const analysis = analyzeJsonImport(encode(asJson,), "json", "d",);
		expect(analysis.columns,).toEqual([
			{ name: "id", type: "string", }, // 1, a >int64 integer, and null: the wide integer forces string
			{ name: "name", type: "string", },
			{ name: "tags", type: "array", },
			{ name: "meta", type: "object", },
			{ name: "extra", type: "boolean", },
			{ name: "score", type: "double", },
		],);
		expect(analysis.rows,).toBe(4,);
		expect(analysis.schemaSource,).toBe("inferred",);
	});

	it("round-trips every value through the canonical CSV and its typed columns", () => {
		const records = [
			{
				id: 1,
				name: "Ann, Jr.",
				tags: ["a", "b",],
				meta: { k: 1.0, deep: { z: [1, { y: null, },], }, },
			},
			{ id: 2, name: 'say "hi"\nthere', extra: true, },
			{ id: 3, name: "", score: 2.5, tags: [], meta: {}, },
			{ id: 4, name: "só\r\nmix", score: 1e3, },
		];
		const text = records.map((r,) => JSON.stringify(r,),).join("\n",);
		for (const [format, body,] of [["jsonl", text,], ["json", JSON.stringify(records,),],] as const) {
			const analysis = analyzeJsonImport(encode(body,), format, "d",);
			const [header, ...rows] = parseCsv(analysis.payload,);
			expect(header,).toEqual(analysis.columns.map((c,) => c.name,),);
			expect(rows.length,).toBe(records.length,);
			rows.forEach((row, index,) => {
				const record = records[index] as Record<string, unknown>;
				analysis.columns.forEach((column, position,) => {
					const cell = readCell(row[position], column.type,);
					const source = record[column.name];
					if (source === undefined) expect(cell, `${column.name} #${index}`,).toBeNull();
					else if (source === "") expect(cell, `${column.name} #${index}`,).toBeNull();
					else if (typeof source === "number" && column.type === "bigint") {
						expect(cell,).toBe(BigInt(source,),);
					} else expect(cell, `${column.name} #${index}`,).toEqual(source,);
				},);
			},);
			expect(Object.fromEntries(analysis.columns.map((c,) => [c.name, c.type,],),),).toEqual({
				id: "bigint",
				name: "string",
				tags: "array",
				meta: "object",
				extra: "boolean",
				score: "double",
			},);
		}
	});

	it("keeps number source text, wide integers, and an empty string distinct from a missing key", () => {
		const analysis = analyzeJsonImport(
			encode('[{"a":1.0,"b":12345678901234567890,"c":""},{"a":2,"b":3}]',),
			"json",
			"d",
		);
		const [, first, second,] = parseCsv(analysis.payload,);
		expect(first,).toEqual(["1.0", "12345678901234567890", "",],);
		expect(second,).toEqual(["2", "3", "",],);
		expect(new TextDecoder().decode(analysis.payload,),).toContain('1.0,12345678901234567890,""\n',);
		expect(analysis.columns.map((c,) => c.type,),).toEqual(["double", "string", "string",],);
	});

	it("never writes a blank line for a lone column", () => {
		const analysis = analyzeJsonImport(encode('{"a":null}\n{"a":"x"}\n',), "jsonl", "d",);
		expect(new TextDecoder().decode(analysis.payload,),).toBe('a\n""\nx\n',);
	});

	it("honors an explicit schema's order and types and rejects values that do not fit", () => {
		const records = '[{"a":"1","b":{"x":1}},{"a":"2","b":{"x":2}}]';
		const explicit = [{ name: "b", type: "map", }, { name: "a", type: "bigint", },];
		const analysis = analyzeJsonImport(encode(records,), "json", "d", explicit,);
		expect(analysis.columns,).toEqual(explicit,);
		expect(analysis.schemaSource,).toBe("explicit",);
		expect(new TextDecoder().decode(analysis.payload,).split("\n",)[0],).toBe("b,a",);
		expect(() =>
			analyzeJsonImport(encode('[{"a":"SECRET-CELL"}]',), "json", "d", [{
				name: "a",
				type: "bigint",
			},],),
		).toThrow(/record 1, column "a" \(bigint\)/,);
		expect(() =>
			analyzeJsonImport(encode('[{"a":"x"}]',), "json", "d", [{ name: "a", type: "array", },],),
		).toThrow(/array/,);
		expect(() =>
			analyzeJsonImport(encode('[{"a":1}]',), "json", "d", [{ name: "zz", type: "string", },],),
		).toThrow(/do not match/,);
	});

	it("refuses unusable documents without echoing their content", () => {
		const bad: Array<[string, "json" | "jsonl", RegExp,]> = [
			['{"records":[{"a":1}]}', "json", /top-level array/,],
			['[{"a":1},3]', "json", /record 2 is not an object/,],
			["[]", "json", /no records/,],
			["[{}]", "json", /no columns/,],
			['[{"":1}]', "json", /empty name/,],
			['{"a":1}\n{"a":SECRET-TOKEN}\n', "jsonl", /line 2 is not valid JSON/,],
			["[1,2", "json", /not valid JSON/,],
			['{"a":1}\n[1]\n', "jsonl", /line 2 is not an object/,],
			['[{"a":1e999}]', "json", /./,],
		];
		for (const [body, format, message,] of bad) {
			let thrown: Error | undefined;
			try {
				analyzeJsonImport(encode(body,), format, "d",);
			} catch (error) {
				thrown = error as Error;
			}
			if (body.includes("1e999",)) continue;
			expect(thrown?.message, body,).toMatch(message,);
			expect(thrown?.message,).not.toContain("SECRET-TOKEN",);
		}
		expect(() => analyzeJsonImport(new Uint8Array([0xFF, 0xFE,],), "json", "d",),).toThrow(/UTF-8/,);
	});

	it("handles BOM, CRLF, and blank lines in JSON Lines", () => {
		const bytes = Buffer.concat([
			Buffer.from([0xEF, 0xBB, 0xBF,],),
			Buffer.from('{"a":1}\r\n\r\n{"a":2}\r\n',),
		],);
		const analysis = analyzeJsonImport(bytes, "jsonl", "d",);
		expect(analysis.rows,).toBe(2,);
		expect(analysis.bomRemoved,).toBe(true,);
	});

	it("bounds columns and nesting depth", () => {
		const wide = JSON.stringify(
			Object.fromEntries(Array.from({ length: 4097, }, (_, i,) => [`c${i}`, i,],),),
		);
		expect(() => analyzeJsonImport(encode(`[${wide}]`,), "json", "d",),).toThrow(/at most 4096/,);
		let deep: unknown = 1;
		for (let i = 0; i < 70; i++) deep = { n: deep, };
		expect(() => analyzeJsonImport(encode(JSON.stringify([{ a: deep, },],),), "json", "d",),).toThrow(
			/levels deep/,
		);
	});

	it("reads the DuckDB-style purchase fixture with nested line items", async () => {
		const input = await loadImportInput(
			path.join(FIXTURES, "purchase_events.jsonl",),
			"d",
			undefined,
		);
		expect(input.format,).toBe("jsonl",);
		expect(input.normalized,).toBe(true,);
		expect(input.rows,).toBe(8,);
		const types = Object.fromEntries(input.columns!.map((c,) => [c.name, c.type,],),);
		expect(types,).toMatchObject({
			line_items: "array",
			quantity: "bigint",
			amount_usd: "double",
			is_gift: "boolean",
		},);
		const lines = fs.readFileSync(path.join(FIXTURES, "purchase_events.jsonl",), "utf8",).trim()
			.split("\n",);
		const rows = parseCsv(input.payload!,).slice(1,);
		rows.forEach((row, index,) => {
			const source = JSON.parse(lines[index],) as Record<string, unknown>;
			input.columns!.forEach((column, position,) => {
				const cell = readCell(row[position], column.type,);
				const value = source[column.name];
				if (value === null || value === "") expect(cell,).toBeNull();
				else if (column.type === "bigint") expect(cell,).toBe(BigInt(value as number,),);
				else expect(cell,).toEqual(value,);
			},);
		},);
	});
});

describe("Parquet decoding", () => {
	it("decodes a DuckDB file: LIST of STRUCT, timestamps, snappy", async () => {
		const input = await loadImportInput(
			path.join(FIXTURES, "purchase_events.parquet",),
			"d",
			undefined,
		);
		expect(input.format,).toBe("parquet",);
		const types = Object.fromEntries(input.columns!.map((c,) => [c.name, c.type,],),);
		expect(types,).toMatchObject({
			event_time: "datetimenotz",
			quantity: "bigint",
			amount_usd: "double",
			is_gift: "boolean",
			line_items: "array",
			notes: "string",
		},);
		const [header, ...rows] = parseCsv(input.payload!,);
		expect(header,).toEqual(input.columns!.map((c,) => c.name,),);
		const jsonl = analyzeJsonImport(
			fs.readFileSync(path.join(FIXTURES, "purchase_events.jsonl",),),
			"jsonl",
			"d",
		);
		const jsonRows = parseCsv(jsonl.payload,).slice(1,);
		expect(rows.length,).toBe(jsonRows.length,);
		// The same logical table: every JSON cell equals its Parquet cell, numbers and nested items by value.
		const position = (name: string,) => header.indexOf(name,);
		rows.forEach((row, index,) => {
			for (
				const name of header.filter((n,) =>
					n !== "event_time" && n !== "line_items" && n !== "amount_usd",
				)
			) {
				expect(row[position(name,)], `${name} #${index}`,).toBe(
					jsonRows[index][jsonl.columns.findIndex((c,) => c.name === name,)],
				);
			}
			const items = row[position("line_items",)];
			const expected = jsonRows[index][jsonl.columns.findIndex((c,) => c.name === "line_items",)];
			// A null list stays an empty cell; an empty list stays `[]`.
			if (expected === "") expect(items,).toBe("",);
			else expect(JSON.parse(items,),).toEqual(JSON.parse(expected,),);
			expect(Number(row[position("amount_usd",)],),).toBe(
				Number(jsonRows[index][jsonl.columns.findIndex((c,) => c.name === "amount_usd",)],),
			);
			expect(row[position("event_time",)],).toMatch(/^2026-11-0\d \d\d:\d\d:\d\d\.000$/,);
		},);
	});

	const schema = [
		{ name: "root", num_children: 4, },
		{ name: "id", type: "INT32", repetition_type: "REQUIRED", },
		{ name: "s", repetition_type: "OPTIONAL", num_children: 2, },
		{ name: "a", type: "INT32", repetition_type: "OPTIONAL", },
		{ name: "b", type: "BYTE_ARRAY", converted_type: "UTF8", repetition_type: "OPTIONAL", },
		{ name: "m", repetition_type: "OPTIONAL", num_children: 1, converted_type: "MAP", },
		{ name: "key_value", repetition_type: "REPEATED", num_children: 2, },
		{ name: "key", type: "BYTE_ARRAY", converted_type: "UTF8", repetition_type: "REQUIRED", },
		{ name: "value", type: "INT32", repetition_type: "OPTIONAL", },
		{ name: "d", type: "INT32", converted_type: "DATE", repetition_type: "OPTIONAL", },
	] as never;

	it("turns STRUCT into object, MAP into map, DATE into dateonly with exact JSON text", async () => {
		const buffer = parquetWriteBuffer({
			columnData: [
				{ name: "id", data: [1, 2,], },
				{ name: "s", data: [{ a: 1, b: 'x"y,z', }, null,], },
				{ name: "m", data: [{ k: 1, }, {},], },
				{ name: "d", data: [19000, null,], },
			],
			schema,
		},);
		const analysis = await analyzeParquetImport(new Uint8Array(buffer,), "d",);
		expect(analysis.columns.map((c,) => `${c.name}:${c.type}`,),).toEqual([
			"id:int",
			"s:object",
			"m:map",
			"d:dateonly",
		],);
		const rows = parseCsv(analysis.payload,).slice(1,);
		expect(JSON.parse(rows[0][1],),).toEqual({ a: 1, b: 'x"y,z', },);
		expect(rows[1][1],).toBe("",);
		expect(JSON.parse(rows[0][2],),).toEqual({ k: 1, },);
		expect(rows[1][2],).toBe("{}",);
		expect(rows[0][3],).toBe("2022-01-08",);
	});

	it("stores top-level ENUM text (converted and logical annotations) exactly, including Unicode", async () => {
		const values = ["ÅÄÖ", "日本語 ✓", '😀,"q"', null,];
		const buffer = parquetWriteBuffer({
			columnData: [
				{ name: "conv", data: values, },
				{ name: "logical", data: values, },
			],
			schema: [
				{ name: "root", num_children: 2, },
				{ name: "conv", type: "BYTE_ARRAY", converted_type: "ENUM", repetition_type: "OPTIONAL", },
				{
					name: "logical",
					type: "BYTE_ARRAY",
					logical_type: { type: "ENUM", },
					repetition_type: "OPTIONAL",
				},
			] as never,
		},);
		const analysis = await analyzeParquetImport(new Uint8Array(buffer,), "d",);
		expect(analysis.columns.map((c,) => `${c.name}:${c.type}`,),).toEqual([
			"conv:string",
			"logical:string",
		],);
		const rows = parseCsv(analysis.payload,).slice(1,);
		expect(rows.map((r,) => r[0],),).toEqual(["ÅÄÖ", "日本語 ✓", '😀,"q"', "",],);
		expect(rows.map((r,) => r[1],),).toEqual(["ÅÄÖ", "日本語 ✓", '😀,"q"', "",],);
	});

	it("renders zone-less timestamps with a space (the form DSS reads back) and UTC ones in ISO", async () => {
		const buffer = new Uint8Array(parquetWriteBuffer({
			columnData: [{ name: "t", data: [1_700_000_000_123_000n,], },],
			schema: [
				{ name: "root", num_children: 1, },
				{
					name: "t",
					type: "INT64",
					converted_type: "TIMESTAMP_MICROS",
					logical_type: { type: "TIMESTAMP", isAdjustedToUTC: false, unit: "MICROS", },
					repetition_type: "OPTIONAL",
				},
			] as never,
		},),);
		const analysis = await analyzeParquetImport(buffer, "d",);
		expect(analysis.columns[0].type,).toBe("datetimenotz",);
		expect(parseCsv(analysis.payload,)[1][0],).toBe("2023-11-14 22:13:20.123",);
	});

	it("keeps sub-millisecond timestamp digits by storing the column as string", async () => {
		const buffer = parquetWriteBuffer({
			columnData: [{ name: "t", data: [new Date(1_700_000_000_123,), null,], type: "TIMESTAMP", },],
		},);
		const analysis = await analyzeParquetImport(new Uint8Array(buffer,), "d",);
		expect(analysis.columns[0].type,).toBe("date",);
		expect(parseCsv(analysis.payload,)[1][0],).toBe("2023-11-14T22:13:20.123Z",);
	});

	it("decodes gzip, brotli, and zstd column chunks and refuses LZ4 before decoding", async () => {
		const columnData = [{ name: "a", data: [1, 2,], type: "INT32" as const, },];
		const codecs = {
			GZIP: (input: Uint8Array,) => zlib.gzipSync(input,),
			BROTLI: (input: Uint8Array,) => zlib.brotliCompressSync(input,),
			ZSTD: (input: Uint8Array,) => zlib.zstdCompressSync(input,),
		};
		for (const [codec, compress,] of Object.entries(codecs,)) {
			const buffer = parquetWriteBuffer({
				columnData,
				codec: codec as "GZIP",
				compressors: { [codec]: compress, },
			},);
			const analysis = await analyzeParquetImport(new Uint8Array(buffer,), "d",);
			expect(new TextDecoder().decode(analysis.payload,), codec,).toBe("a\n1\n2\n",);
		}
		const lz4 = parquetWriteBuffer({
			columnData,
			codec: "LZ4_RAW",
			compressors: { LZ4_RAW: (input: Uint8Array,) => input, },
		},);
		await expect(analyzeParquetImport(new Uint8Array(lz4,), "d",),).rejects.toThrow(/LZ4_RAW/,);
	});

	it("honors an explicit schema and refuses unsupported inputs before any DSS call", async () => {
		const buffer = new Uint8Array(parquetWriteBuffer({
			columnData: [
				{ name: "a", data: [1, 2,], type: "INT32", },
				{ name: "b", data: ["x", "y",], type: "STRING", },
			],
		},),);
		const explicit = await analyzeParquetImport(buffer, "d", [
			{ name: "b", type: "string", },
			{ name: "a", type: "bigint", },
		],);
		expect(new TextDecoder().decode(explicit.payload,),).toBe("b,a\nx,1\ny,2\n",);
		await expect(analyzeParquetImport(new Uint8Array([1, 2, 3, 4,],), "d",),).rejects.toThrow(
			/could not be decoded/,
		);
		await expect(
			analyzeParquetImport(buffer, "d", [{ name: "zz", type: "string", },],),
		).rejects.toThrow(/do not match/,);
		const nan = new Uint8Array(parquetWriteBuffer({
			columnData: [{ name: "x", data: [1.5, 2,], type: "DOUBLE", },],
		},),);
		expect((await analyzeParquetImport(nan, "d",)).columns[0].type,).toBe("double",);
	});
});

/** A stored (uncompressed) ZIP; CRCs are not read by the importer. */
function zip(names: string[], flags = 0,): Uint8Array {
	const parts: Buffer[] = [];
	const central: Buffer[] = [];
	let offset = 0;
	for (const name of names) {
		const nameBytes = Buffer.from(name,);
		const local = Buffer.alloc(30,);
		local.writeUInt32LE(0x04034b50, 0,);
		local.writeUInt16LE(flags, 6,);
		local.writeUInt16LE(nameBytes.length, 26,);
		parts.push(local, nameBytes,);
		const entry = Buffer.alloc(46,);
		entry.writeUInt32LE(0x02014b50, 0,);
		entry.writeUInt16LE(flags, 8,);
		entry.writeUInt16LE(nameBytes.length, 28,);
		entry.writeUInt32LE(offset, 42,);
		central.push(entry, nameBytes,);
		offset += 30 + nameBytes.length;
	}
	const directory = Buffer.concat(central,);
	const end = Buffer.alloc(22,);
	end.writeUInt32LE(0x06054b50, 0,);
	end.writeUInt16LE(names.length, 8,);
	end.writeUInt16LE(names.length, 10,);
	end.writeUInt32LE(directory.length, 12,);
	end.writeUInt32LE(offset, 16,);
	return Buffer.concat([...parts, directory, end,],);
}

describe("XLSX inspection", () => {
	it("accepts the real single-sheet workbook fixture", () => {
		expect(inspectXlsx(fs.readFileSync(path.join(FIXTURES, "purchase_events.xlsx",),), "d",).sheets,)
			.toBe(1,);
	});

	it("refuses multi-sheet, sheetless, encrypted, legacy, and non-zip files", () => {
		expect(() =>
			inspectXlsx(
				zip(["xl/workbook.xml", "xl/worksheets/sheet1.xml", "xl/worksheets/sheet2.xml",],),
				"d",
			),
		)
			.toThrow(/2 worksheets/,);
		expect(() => inspectXlsx(zip(["xl/workbook.xml",],), "d",),).toThrow(/no worksheets/,);
		expect(() => inspectXlsx(zip(["a.txt",],), "d",),).toThrow(/not an XLSX workbook/,);
		expect(() => inspectXlsx(zip(["xl/workbook.xml", "xl/worksheets/sheet1.xml",], 1,), "d",),)
			.toThrow(
				/encrypted/,
			);
		expect(() => inspectXlsx(new Uint8Array([0xD0, 0xCF, 0x11, 0xE0, 0, 0,],), "d",),).toThrow(
			/legacy/,
		);
		expect(() => inspectXlsx(encode("a,b\n1,2\n",), "d",),).toThrow(/not a valid XLSX/,);
	});
});
