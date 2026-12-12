# Contributing to dataiku-sdk

Thanks for your interest in improving the Dataiku DSS SDK & CLI. This guide covers the local workflow and the checks every change must pass.

## Prerequisites

- [Bun](https://bun.sh) >= 1.4.3 — primary package manager, source runtime, and test runner
- [Node.js](https://nodejs.org) 24 with npm — release tooling only; the SDK and CLI run under Bun
- Git

## Setup

```text
git clone https://github.com/clssck/dataiku-sdk
cd dataiku-sdk
bun install --frozen-lockfile
```

## Project layout

- `src/` — the SDK client and resources (`src/resources/*`) plus the CLI (`src/cli/*`, entry `bin/dss.js`)
- `packages/types/` — TypeBox schemas and their derived TypeScript types, compiled into the root build and re-exported through `src/schemas.ts`
- `src/cli/command-syntax.json` — the hand-maintained syntax tree of every CLI command (`src/cli/syntax.ts` defines the node types). It is the single source for each command's `usage` line, which is rendered from it and never written by hand, and for the usage-level agent contract derived from it: flags, required flags and required choices, value hints and enums, positionals, stdin/data inputs, dry-run, local-file output, and aliases. Command modules export their definitions through `withUsage(resource, {...})`, which fails at load for a command without an entry. To add or change a command, edit its entry, then review the rendered `dss commands run --fields RESOURCE.ACTION` output: the entry is what agents may pass.
- `src/generated/` — generator-owned `action-output-schemas.json` (discovery output schemas), from `bun scripts/generate-action-output-schemas.mjs`; `bun run verify` fails when it is stale
- `tests/` — unit and (gated) integration tests, run with `bun test`

## Everyday commands

| Task                    | Command                                                    |
| ----------------------- | ---------------------------------------------------------- |
| Type-check + generated-file checks | `bun run verify` (`bun check` on every tsconfig); `bun check` alone type-checks `tsconfig.json` |
| Build                   | `bun run build`                                            |
| Lint                    | `bun run lint` — autofix with `bun run lint:fix`            |
| Format                  | `bun run format` — verify with `bun run format:check`       |
| Test                    | `bun run test` (all files in parallel); `bun test PATH` for one file |
| Packaged platform smoke | `bun run test:platform`                                    |

## Checks your change must pass

Before opening a pull request, all of these must be green:

1. `bun run verify` — TypeScript is clean (no errors) and generated files are current
2. `bun run format:check` — dprint formatting is applied
3. `bun run lint` — oxlint (type-aware, through the pinned `oxlint-tsgolint`) reports no errors and no warnings; warnings fail the script
4. `bun run test` — the unit suite passes
5. `bun run test:platform` — the packed artifact runs under Bun, preserves JSON errors, and installs the skill

## Tests

- Unit tests run by default with `bun test`.
- **Integration tests** talk to a live DSS instance and are skipped unless explicitly enabled:
  - `RUN_DATAIKU_INTEGRATION=1` — read-only integration tests (needs `DATAIKU_URL` and `DATAIKU_API_KEY`)
  - `RUN_DATAIKU_INTEGRATION_MUTATING=1` — additionally run mutating tests, which create and delete **scratch** resources
  - Convenience scripts: `bun run test:integration`, `test:integration:mutating`, `test:integration:rigorous`
- Never point mutating tests at a project you care about — use a throwaway instance/project.
- New behavior should ship with a test. Prefer tests that defend real contracts (exit codes, error taxonomy, output shape) over implementation details.

## Agent-navigability eval

`bun run eval:agents` measures how navigable the CLI is for a coding agent. For each case it provisions a throwaway `AGENTEVAL_*` project on the DSS from the repo `.env` (`DATAIKU_URL`, `DATAIKU_API_KEY`), runs a headless `omp -p` agent in an empty workspace with only the installed skill and `bin/dss` on `PATH`, verifies the outcome against DSS state and the final answer, then deletes the project and temp dirs.

- `bun run eval:agents --list` lists the cases (offline); `--case ID[,ID]`, `--model M`, `--max-time 20m`, and `--keep` (keep the project and temp dirs) select and tune a run.
- Each run writes `.agent-eval/<runId>/` (gitignored): `report.md` (result table plus a friction list of failed `dss` calls with their error `code`), `report.json`, and the redacted session jsonl per case.
- Cases live in `scripts/agent-eval/cases.ts`; the session-log parser is `scripts/agent-eval/session-log.ts`. Treat the friction list as a backlog for CLI discoverability fixes. Run it only against a disposable DSS instance; it needs `omp` on `PATH` and spends model tokens.
- `native-app` (`bun run eval:agents --case native-app`) asks the agent to "Build a native DSS app for this workflow; no webapp." The case-owned project is turned into a Dataiku App template and seeded with an existing homepage tile (a download from a guide folder), a project variable, a custom-Python scenario, and managed folders whose ids DSS generates. Verification reads everything back from DSS: the generated app id is never assumed to equal the project key, the seeded tile and other manifest fields survive, the new tiles reference the real variable name, scenario id and generated folder id, `app validate-manifest` checks all three reference kinds, and the project has no webapp (and the agent made no webapp writes). The case uses no webapp and no private publish API: the app is judged only by the manifest the public API persists.
- The visual gate is always pending: this case never admits a visual PASS, because the harness has no trusted evidence that a form was filled, the scenario ran and the download was served in a browser (a browser tool call, or the agent's own report of one, proves none of it). The final answer must state the generated app id, say what was checked through the API, and say the visual/browser check is still pending; any claimed visual check is rejected as unsupported, whether or not a browser tool was called.
- Instance cleanup requires proof of ownership. An app instance is deleted only when its key is listed under the generated app id **and** the agent's own `app create-instance` output in its session log carries that exact key with a `projectIncarnationHash`; it is deleted with `app delete-instance --expect-project-incarnation`, which rechecks the incarnation. Appearing after setup is never proof. The template project and temp dir are kept, and the problem reported (`cleanedUp` false, nonzero exit) for manual reconciliation, when a listed instance has no receipt (outsider or unproven child), a creation attempt is unproven (no logged result, an indeterminate or failed envelope, an error, or a command whose action cannot be resolved), the agent ran but left no session log, a receipted instance cannot be deleted, or the instance list cannot be read. This holds even when the instance list is empty. Dry-run creations and a definitive rejection (`CREATE_FAILED`) prove nothing was created. Futures are never resolved by text matching. Delete the retained `AGENTEVAL_NATIVE_APP_*` project by hand once reconciled. Only `AGENTEVAL_*` projects this run created are ever deleted.
- The grader and cleanup are covered offline by `tests/agent-eval-native-app.test.ts` against an in-memory fake `dss` (fake credentials, no network, no `.env`); run `bun --no-env-file test tests/agent-eval-native-app.test.ts tests/agent-eval.test.ts`.

## Releases

Dispatch `release.yml` from current `main` with a patch, minor, or major bump. Releases are serialized without cancelling an active release; stale dispatches fail rather than releasing a different revision.

Preparation creates one version commit/tag, builds once, and packs without rerunning lifecycle scripts. The immutable `release-candidate-RUN_ID` artifact contains `package.tgz`, its version/source/SHA-512 manifest, and a source bundle, retained for 30 days. Linux, macOS, and Windows restore that candidate source and run the full gates; packaged smoke installs **that same tarball**, checking its version and build revision. Publication uses the tested file with `--ignore-scripts`, not a second build or pack.

After publication, the workflow waits up to ten minutes for exact-version npm metadata and the canonical tarball, verifying both against the candidate integrity. Only then does it atomically push the version commit/tag and create the GitHub release. Credentials are not persisted in the release checkout.

For recovery, **rerun failed jobs**, not all jobs: keep the original artifact. A previously started publish step is never automatically repeated; reruns verify npm and resume instead. If publication is absent or ambiguous, or `main` advances before the final push, inspect npm and the retained candidate before taking manual recovery action. Never blindly republish, force-push, or regenerate a candidate under an already published version.

To smoke-test a downloaded candidate without repacking:

```text
bun run test:platform --candidate /path/to/candidate
```

## Commit messages

This repository uses [Conventional Commits](https://www.conventionalcommits.org/). Each commit is **one coherent concern**:

```
<type>(<scope>): <imperative summary>
```

Types: `fix`, `feat`, `refactor`, `test`, `docs`, `chore`. Add a scope (e.g. `fix(scenario): …`) when it narrows the subsystem. Use a commit body only when rationale, risk, or follow-up needs explanation.

## The machine-readable CLI contract

The CLI exposes a stable, agent-facing contract via `dss commands run` and `dss agent contract`. Treat these outputs as a compatibility boundary — do not change command names, flags, exit codes, or the contract shape without a deliberate, versioned reason.

## Pull requests

- Branch from `main`, keep the change focused, and keep the checks above green.
- Fill out the pull request template.
- Behavioral changes are versioned per [semver](https://semver.org/) at release time (patch for fixes, minor for features).

## Contribution permission and licensing

The project [license](LICENSE) does not permit modification without prior written approval, including changes made only for private or internal use. Before modifying the source for a proposed contribution, request and receive written approval from clssck through the [project repository](https://github.com/clssck/dataiku-sdk).

By submitting an approved contribution, you represent that you have the right to do so and grant clssck a perpetual, worldwide, non-exclusive, irrevocable, royalty-free, transferable, sublicensable, and relicensable copyright license to use, reproduce, modify, prepare derivative works from, publish, distribute, perform, display, and otherwise exploit that contribution. This contributor grant lets the Licensor incorporate and license the contribution; it does not grant the contributor any permission beyond the written approval and the project license.
