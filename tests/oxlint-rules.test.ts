import { afterAll, expect, it, } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile, } from "node:fs/promises";
import { tmpdir, } from "node:os";
import { dirname, join, relative, resolve, sep, } from "node:path";

type Diagnostic = { filename: string; code: string; severity: string; };
type Override = { files: string[]; rules: Record<string, unknown>; };
type Fixture = { cases: Record<string, string>; overrides: Override[]; };

const fixtures = new Map<string, Fixture>();
const stopLint = new AbortController();
let lintRun: Promise<Diagnostic[]> | undefined;

afterAll(async () => {
	stopLint.abort();
	// Tests report the run's failure; teardown only waits for the child and scratch files.
	await lintRun?.catch(() => undefined,);
},);

async function lintFixtures(): Promise<Diagnostic[]> {
	const directory = await mkdtemp(join(tmpdir(), "dss-lint-",),);
	try {
		// Resolve overrides from the child's cwd, even when TMPDIR is a symlink (macOS /var).
		const config = "config.json";
		const overrides: Override[] = [];
		const files = new Set<string>();
		for (const [scope, fixture,] of fixtures) {
			for (const override of fixture.overrides) {
				overrides.push({
					files: override.files.map(pattern => `${scope}/${pattern}`,),
					rules: override.rules,
				},);
			}
			for (const [name, code,] of Object.entries(fixture.cases,)) {
				const path = `${scope}/${name}.ts`;
				const file = join(directory, path,);
				await mkdir(dirname(file,), { recursive: true, },);
				await writeFile(file, code,);
				files.add(path,);
			}
		}
		await writeFile(
			join(directory, config,),
			JSON.stringify({
				categories: { correctness: "off", },
				jsPlugins: [{ name: "dss", specifier: resolve("tools/oxlint/index.ts",), },],
				overrides,
			},),
		);
		// One worker for these small fixtures; regular files avoid subprocess pipe backpressure.
		const stdout = Bun.file(join(directory, "stdout.json",),);
		const stderr = Bun.file(join(directory, "stderr.txt",),);
		const child = Bun.spawn([
			process.execPath,
			"--no-env-file",
			resolve("node_modules/oxlint/bin/oxlint",),
			"--config",
			config,
			"--format",
			"json",
			"--no-ignore",
			"--threads=1",
			".",
		], {
			cwd: directory,
			stdin: "ignore",
			stdout,
			stderr,
			signal: stopLint.signal,
			killSignal: "SIGKILL",
		},);
		const exit = await child.exited;
		const output = await stdout.text();
		const errors = await stderr.text();
		const context = `Oxlint exit ${exit} (signal ${child.signalCode ?? "none"}):\n${errors}${output}`;
		expect(errors, context,).toBe("",);
		expect(exit, context,).toBe(1,);
		let report: { diagnostics: Diagnostic[]; number_of_files: number; };
		try {
			report = JSON.parse(output,) as typeof report;
		} catch (cause) {
			throw new Error(context, { cause, },);
		}
		expect(report.number_of_files, context,).toBe(files.size,);
		return report.diagnostics.map(({ filename: reportedPath, code, severity, },) => {
			const filename = relative(directory, resolve(directory, reportedPath,),).split(sep,).join("/",);
			expect(files.has(filename,), context,).toBe(true,);
			return { filename, code, severity, };
		},);
	} finally {
		await rm(directory, { recursive: true, force: true, },);
	}
}

function assertDiagnostics(scope: string, code: string, expected: string[],): Promise<void> {
	lintRun ??= lintFixtures();
	return lintRun.then(diagnostics => {
		const actual = diagnostics.filter(diagnostic => diagnostic.filename.startsWith(`${scope}/`,),);
		actual.sort((a, b,) => a.filename.localeCompare(b.filename,),);
		expect(actual,).toEqual(expected.map(name => ({
			filename: `${scope}/${name}.ts`,
			code,
			severity: "error",
		}),),);
	},);
}

function lint(
	rule: string,
	title: string,
	cases: Record<string, string>,
	expected: string[],
): void {
	fixtures.set(rule, {
		cases,
		overrides: [{ files: ["**",], rules: { [`dss/${rule}`]: "error", }, },],
	},);
	it(title, () => assertDiagnostics(rule, `dss(${rule})`, expected,),);
}

lint(
	"no-chained-type-assertions",
	"rejects nested assertions while allowing a single validated boundary",
	{
		bad: "declare const value: string; export const result = (value as unknown) as number;",
		angle: "declare const value: string; export const result = <number><unknown>value;",
		good:
			"declare const value: unknown; export const result = typeof value === 'string' ? value : undefined;",
		single: "declare const value: unknown; export const result = value as string;",
	},
	["angle", "bad",],
);

lint(
	"no-widen-then-assert",
	"tracks widened bindings without confusing shadowed or runtime-built values",
	{
		bad:
			"export function f(input: string) { const widened: unknown = input; return widened as string; }",
		shadow:
			"export function f(input: string) { const widened: unknown = input; return function(widened: unknown) { return widened as string; }; }",
		boundary:
			"export function f(input: unknown) { const value: unknown = input; return value as string; }",
		built:
			"export function f(input: object) { const out: Record<string, unknown> = {}; Object.assign(out, input); return out as typeof input; }",
	},
	["bad",],
);

lint(
	"no-reduce-accumulator-copy",
	"detects repeated accumulator copies but permits mutation and shadowed names",
	{
		concat: "export const result = [1].reduce((acc, x) => acc.concat(x), []);",
		assign: "export const result = [1].reduce((acc, x) => Object.assign({}, acc, {x}), {});",
		from: "export const result = [1].reduce((acc, x) => Array.from(acc), []);",
		slice: "export const result = [1].reduceRight((acc, x) => acc['slice'](), []);",
		good: "export const result = [1].reduce((acc, x) => { acc.push(x); return acc; }, []);",
		shadow:
			"export const result = [1].reduce((acc, x) => { const copy = (acc) => acc.slice(); acc.push(copy([x])); return acc; }, []);",
		mutate: "export const result = [1].reduce((acc, x) => Object.assign(acc, {x}), {});",
	},
	["assign", "concat", "from", "slice",],
);

lint(
	"no-uncoded-errors",
	"requires coded errors in src, including promise rejections",
	{
		"src/thrown": "export function f() { throw new Error('x'); }",
		"src/typed": "export function f() { throw new TypeError('x'); }",
		"src/rejected": "export const p = new Promise((_r, reject) => reject(new Error('x')));",
		"src/coded": "class Coded extends Error {} export function f() { throw new Coded('x'); }",
		"src/wrapped": "export const e = (x: unknown) => x instanceof Error ? x : new Error(String(x));",
		"src/promise": "export const p = Promise.reject(new RangeError('x'));",
		"src/callback": "export function f(cb: (e: Error) => void) { cb(new Error('x')); }",
		"src/check": "export const isErr = (x: unknown) => x instanceof Error;",
		"outside": "export function f() { throw new Error('x'); }",
	},
	["src/callback", "src/promise", "src/rejected", "src/thrown", "src/typed", "src/wrapped",],
);

lint(
	"no-raw-json-parse-in-resources",
	"allows JSON.parse only in the try block of a try/catch in resources",
	{
		"src/resources/bare": "export const v = JSON.parse('1');",
		"src/resources/guarded":
			"export function f() { try { return JSON.parse('1'); } catch { return 0; } }",
		"src/resources/incatch":
			"export function f() { try { return 1; } catch { return JSON.parse('1'); } }",
		"src/resources/finallyonly":
			"export function f() { try { return JSON.parse('1'); } finally { void 0; } }",
		"src/cli/elsewhere": "export const v = JSON.parse('1');",
	},
	["src/resources/bare", "src/resources/finallyonly", "src/resources/incatch",],
);

lint(
	"no-direct-process-env",
	"confines process.env reads to the environment-owning modules",
	{
		"src/cli/env": "export const v = process.env.DATAIKU_URL;",
		"src/cli/other": "export const v = process.env.DATAIKU_URL;",
		"src/cli/disabled":
			"// oxlint-disable-next-line dss/no-direct-process-env -- reason\nexport const v = process.env.X;",
	},
	["src/cli/other",],
);

lint(
	"no-usage-literals",
	"renders usage from the syntax table instead of hand-written lines",
	{
		"src/message": "export const m = 'Usage: dss foo bar';",
		"src/template": "export const m = (x: string) => `Usage: dss ${x}`;",
		"src/argument":
			"export const check = (requireArgs: (...a: unknown[]) => void) => requireArgs([], 1, 'dss foo bar <id>');",
		"src/binding": "export const FOO_USAGE = 'dss foo bar';",
		"src/plain": "export const hint = 'dss foo bar';",
		"outside": "export const m = 'Usage: dss foo bar';",
	},
	["src/argument", "src/binding", "src/message", "src/template",],
);

lint(
	"no-raw-number-coercion",
	"sends every flag-derived number through the validating coercion helpers",
	{
		"src/cli/direct": "export function h(f: Record<string, string>) { return Number(f['x']); }",
		"src/cli/parse":
			"export function h(flags: Record<string, string>) { return parseInt(flags['x'], 10); }",
		"src/cli/parsefloat":
			"export function h(f: Record<string, string>) { return Number.parseFloat(f.x); }",
		"src/cli/unary": "export function h(f: Record<string, string>) { return +f['x']; }",
		"src/cli/viaconst":
			"export function h(f: Record<string, string>) { const raw = f['x'] as string; return Number(raw); }",
		"src/cli/helper":
			"export function h(f: Record<string, string>, num: (v: string, n: string) => number) { return num(f['x'], '--x'); }",
		"src/cli/plain": "export function h(value: string) { return Number(value); }",
		"src/cli/otherfn":
			"export function h(f: Record<string, string>) { const raw = f['x']; return () => Number(raw); }",
		"src/cli/coerce": "export function h(f: Record<string, string>) { return Number(f['x']); }",
		"src/other/outside": "export function h(f: Record<string, string>) { return Number(f['x']); }",
	},
	["src/cli/direct", "src/cli/parse", "src/cli/parsefloat", "src/cli/unary", "src/cli/viaconst",],
);

lint(
	"no-unbounded-response-body",
	"keeps buffered response reads on the client's bounded readers",
	{
		"src/resources/text": "export const f = (res: Response) => res.text();",
		"src/resources/json": "export const f = (response: Response) => response.json();",
		"src/resources/bytes": "export const f = () => new Response('x').arrayBuffer();",
		"src/cli/blob": "export const f = (r: Response) => r.blob();",
		"src/resources/file": "export const f = () => Bun.file('p').text();",
		"src/resources/memory": "export const f = () => new Blob(['x']).text();",
		"src/resources/arguments":
			"export const f = (res: { text(x: string): string; }) => res.text('x');",
		"src/resources/client":
			"export const f = (c: { getText(p: string): Promise<string>; }) => c.getText('/p');",
		"src/client": "export const f = (res: Response) => res.text();",
		"src/utils/raw": "export const f = (res: Response) => res.text();",
	},
	["src/cli/blob", "src/resources/bytes", "src/resources/json", "src/resources/text",],
);

const imports = "import { readStdinText, requireContentSource } from '../coerce.js';\n";
lint(
	"no-implicit-stdin",
	"reads stdin only behind an explicit stdin test or a content-source requirement",
	{
		"src/cli/commands/bare": `${imports}export const f = () => readStdinText();`,
		"src/cli/commands/fallback":
			`${imports}export function h(f: Record<string, unknown>) { return typeof f['file'] === 'string' ? 'file' : readStdinText(); }`,
		"src/cli/commands/late":
			`${imports}export function h(f: Record<string, unknown>) { const t = readStdinText(); requireContentSource(f, 'u'); return t; }`,
		"src/cli/commands/otherfn":
			`${imports}export function a(f: Record<string, unknown>) { requireContentSource(f, 'u'); }\nexport function b() { return readStdinText(); }`,
		"src/cli/commands/reference": `${imports}export const sources = [{ read: readStdinText, }];`,
		"src/cli/helpers/unguarded": `${imports}export const f = () => readStdinText();`,
		"src/cli/commands/flag":
			`${imports}export function h(f: Record<string, unknown>) { if (f['stdin'] === true) { return readStdinText(); } return ''; }`,
		"src/cli/commands/marker":
			`${imports}export function h(v: string) { return v === '-' ? readStdinText() : v; }`,
		"src/cli/commands/required":
			`${imports}export function h(f: Record<string, unknown>) { requireContentSource(f, 'u'); return typeof f['file'] === 'string' ? 'file' : readStdinText(); }`,
		"src/cli/commands/refguard":
			`${imports}export function h(f: Record<string, unknown>, sources: unknown[]) { if (f['stdin'] === true) sources.push({ read: readStdinText, }); }`,
		"src/cli/commands/named": "export function readStdinText() { return ''; }",
		"src/cli/coerce": `${imports}export const f = () => readStdinText();`,
	},
	[
		"src/cli/commands/bare",
		"src/cli/commands/fallback",
		"src/cli/commands/late",
		"src/cli/commands/otherfn",
		"src/cli/commands/reference",
		"src/cli/helpers/unguarded",
	],
);

lint(
	"no-chmod-after-write",
	"rejects chmod to an owner-only mode after a write without a mode option",
	{
		"src/bad":
			"import { chmodSync, writeFileSync } from 'node:fs'; export function save(p: string, d: string) { writeFileSync(p, d); chmodSync(p, 0o600); }",
		"src/promises":
			"import { chmod, writeFile } from 'node:fs/promises'; export async function save(p: string, d: string) { await writeFile(p, d); await chmod(p, 0o700); }",
		"src/bunwrite":
			"import * as fs from 'node:fs'; export async function save(p: string, d: string) { await Bun.write(p, d); fs.chmodSync(p, 0o400); }",
		"src/fd":
			"import { fchmodSync, writeFileSync } from 'node:fs'; export function save(fd: number, d: string) { writeFileSync('p', d); fchmodSync(fd, 0o600); }",
		"src/moded":
			"import { chmodSync, writeFileSync } from 'node:fs'; export function save(p: string, d: string) { writeFileSync(p, d, { mode: 0o600, }); chmodSync(p, 0o600); }",
		"src/chmodonly":
			"import { chmodSync } from 'node:fs'; export function save(p: string) { chmodSync(p, 0o600); }",
		"src/wide":
			"import { chmodSync, writeFileSync } from 'node:fs'; export function save(p: string, d: string) { writeFileSync(p, d); chmodSync(p, 0o644); }",
		"src/split":
			"import { chmodSync, writeFileSync } from 'node:fs'; export function a(p: string, d: string) { writeFileSync(p, d); }\nexport function b(p: string) { chmodSync(p, 0o600); }",
		"elsewhere/late":
			"import { chmodSync, writeFileSync } from 'node:fs'; export function save(p: string, d: string) { writeFileSync(p, d); chmodSync(p, 0o600); }",
	},
	["src/bad", "src/bunwrite", "src/fd", "src/promises",],
);

const repoConfig = await Bun.file(resolve(".oxlintrc.json",),).json() as { overrides: Override[]; };
const networkScope = "no-restricted-globals";
const networkOverrides = repoConfig.overrides.flatMap(override => {
	const rule = override.rules?.[networkScope];
	return rule === undefined ? [] : [{ files: override.files, rules: { [networkScope]: rule, }, },];
},);
fixtures.set(networkScope, {
	overrides: networkOverrides,
	cases: {
		"src/direct": "export const r = fetch('http://example.test');",
		"src/xhr": "export const r = new XMLHttpRequest();",
		"src/socket": "export const r = new WebSocket('ws://example.test');",
		"src/client": "export const r = fetch('http://example.test');",
		"src/member": "export const r = (c: { fetch(): void; }) => c.fetch();",
		"src/shadow": "export const r = (fetch: () => void) => fetch();",
		"tests/outside": "export const r = fetch('http://example.test');",
	},
},);
it("routes network access through DataikuClient using the repository's restricted-globals override", async () => {
	expect(networkOverrides,).toHaveLength(2,);
	await assertDiagnostics(networkScope, "eslint(no-restricted-globals)", [
		"src/direct",
		"src/socket",
		"src/xhr",
	],);
});
