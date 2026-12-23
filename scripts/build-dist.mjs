#!/usr/bin/env bun
// Emit the published dist/ tree with Bun's compiler: one .js and one .d.ts per
// source file, type-checked, plus the JSON modules the sources import (Bun
// transpiles files one by one and does not copy those).
import { join, resolve, } from "node:path";

const root = resolve(import.meta.dir, "..",);
const outdir = join(root, "dist",);

const scan = (pattern,) =>
	[...new Bun.Glob(pattern,).scanSync({ cwd: root, },),]
		.map((path,) => path.replaceAll("\\", "/",),)
		.sort();

const build = Bun.spawnSync([
	process.execPath,
	"build",
	"--no-bundle",
	"--dts",
	"--target=bun",
	"--root=.",
	`--outdir=${outdir}`,
	...scan("src/**/*.ts",),
	...scan("packages/types/src/**/*.ts",),
], { cwd: root, stdout: "pipe", stderr: "inherit", },);
if (build.exitCode !== 0) {
	process.stderr.write(build.stdout,);
	process.exit(build.exitCode || 1,);
}

for (const path of scan("src/**/*.json",)) {
	await Bun.write(join(outdir, path,), Bun.file(join(root, path,),),);
}
