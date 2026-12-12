import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { checkPackagedFeatures, } from "./platform-smoke/features.mjs";
import { verifyCandidate, } from "./release-candidate.mjs";
const root = path.resolve(import.meta.dir, "..",);
const tempRoot = fs.mkdtempSync(path.join(os.tmpdir(), "dataiku-sdk-platform-",),);

function assert(condition, message,) {
	if (!condition) throw new Error(message,);
}

function run(command, args, options = {},) {
	const result = Bun.spawnSync([command, ...args,], {
		cwd: root,
		stdout: "pipe",
		stderr: "inherit",
		...options,
	},);
	if (result.exitCode !== 0) {
		throw new Error(
			`${command} ${
				args.join(" ",)
			} failed with exit code ${result.exitCode}: ${result.stdout.toString()}`,
		);
	}
	return result.stdout.toString();
}

try {
	const packDir = path.join(tempRoot, "packed artifact",);
	const installDir = path.join(tempRoot, "installed package",);
	const skillTarget = path.join(tempRoot, "skill target",);
	fs.mkdirSync(packDir, { recursive: true, },);
	await Bun.write(path.join(installDir, "package.json",), '{"private":true}\n',);

	const [option, candidateDirectory, ...extra] = process.argv.slice(2,);
	assert(
		option === undefined || (option === "--candidate" && candidateDirectory && extra.length === 0),
		"Usage: platform-smoke.mjs [--candidate DIRECTORY]",
	);
	const candidate = candidateDirectory ? verifyCandidate(candidateDirectory,) : undefined;
	let tarball;
	if (candidateDirectory) {
		tarball = path.resolve(candidateDirectory, "package.tgz",);
	} else {
		const packOutput = run(process.execPath, [
			"--no-env-file",
			"pm",
			"pack",
			`--destination=${packDir}`,
			"--quiet",
		],);
		const packedPath = packOutput.trim().split(/\r?\n/,).at(-1,);
		assert(typeof packedPath === "string" && packedPath.length > 0, "Bun pack omitted filename",);
		tarball = path.isAbsolute(packedPath,) ? packedPath : path.join(packDir, packedPath,);
	}
	assert(await Bun.file(tarball,).exists(), `packed artifact is missing: ${tarball}`,);

	run(process.execPath, [
		"--no-env-file",
		"add",
		"--cwd",
		installDir,
		"--no-save",
		"--ignore-scripts",
		tarball,
	],);

	const cli = path.join(installDir, "node_modules", "dataiku-sdk", "bin", "dss.js",);
	assert(await Bun.file(cli,).exists(), `installed CLI entrypoint is missing: ${cli}`,);

	const version = JSON.parse(
		run(process.execPath, ["--no-env-file", cli, "version",], { cwd: installDir, },),
	);
	assert(typeof version.version === "string", "Bun packaged CLI version output is invalid",);
	if (candidate) {
		assert(
			version.version === candidate.version,
			"Installed candidate version differs from its manifest",
		);
		assert(
			version.buildRevision === candidate.commit,
			"Installed candidate build revision differs from its manifest",
		);
	}
	const bunxVersion = JSON.parse(
		run(process.execPath, ["--no-env-file", "x", "--no-install", "--bun", "dss", "version",], {
			cwd: installDir,
		},),
	);
	assert(bunxVersion.version === version.version, "bunx reported the wrong packaged CLI version",);
	assert(bunxVersion.runtime === "bun", "bunx did not execute the packaged CLI under Bun",);

	const skillResult = JSON.parse(
		run(process.execPath, [
			"--no-env-file",
			cli,
			"install-skill",
			"--agent",
			"claude",
			"--target",
			skillTarget,
		], { cwd: installDir, },),
	);
	const skillPath = path.join(skillTarget, ".claude", "skills", "dataiku-dss", "SKILL.md",);
	assert(skillResult.installed?.[0]?.path === skillPath, "skill installer returned the wrong path",);
	const skill = await Bun.file(skillPath,).text();
	for (const match of skill.matchAll(/\]\((references\/[^)]+)\)/g,)) {
		const relativePath = match[1];
		const installedReference = await Bun.file(path.join(path.dirname(skillPath,), relativePath,),)
			.bytes();
		const packagedReference = await Bun.file(
			path.join(installDir, "node_modules", "dataiku-sdk", "skills", "dataiku-dss", relativePath,),
		).bytes();
		assert(
			Bun.deepEquals(installedReference, packagedReference,),
			`installed skill reference differs from packaged bytes: ${relativePath}`,
		);
	}
	for (const file of skillResult.installed[0].files) {
		assert(await Bun.file(file.path,).exists(), `bundled skill file is missing: ${file.path}`,);
	}

	const installedPackage = path.dirname(path.dirname(cli,),);
	const fixtureFiles = [
		...new Bun.Glob("**/purchase_events.*",).scanSync({ cwd: installedPackage, },),
	];
	assert(
		fixtureFiles.length === 0,
		`import test fixtures shipped in the tarball: ${fixtureFiles.join(", ",)}`,
	);

	await checkPackagedFeatures(cli, path.join(tempRoot, "clean CLI cwd",),);

	const failure = Bun.spawnSync([process.execPath, "--no-env-file", cli, "not-a-resource",], {
		cwd: installDir,
		stdout: "pipe",
		stderr: "pipe",
	},);
	assert(
		failure.exitCode === 1,
		`packaged CLI returned unexpected error status: ${failure.exitCode}`,
	);
	assert(failure.stderr.toString() === "", "packaged CLI wrote error output to stderr",);
	const error = JSON.parse(failure.stdout.toString(),);
	assert(error.type === "error" && error.exitCode === 1, "packaged CLI error envelope is invalid",);

	process.stdout.write(`${
		JSON.stringify({
			ok: true,
			platform: process.platform,
			arch: process.arch,
			bun: globalThis.Bun.version,
			version: version.version,
		},)
	}\n`,);
} finally {
	fs.rmSync(tempRoot, { recursive: true, force: true, maxRetries: 3, },);
}
