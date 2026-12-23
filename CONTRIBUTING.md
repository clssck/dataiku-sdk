# Contributing to dataiku-sdk

Thanks for your interest in improving the Dataiku DSS SDK & CLI. This guide covers the local workflow and the checks every change must pass.

## Prerequisites

- [Bun](https://bun.sh) >= 1.5.0 — primary package manager, source runtime, and test runner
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
2. `bun run format:check` — `bun fmt` formatting is applied (configured in `bunfig.toml`)
3. `bun run lint` — `bun lint` (type-aware, configured in `.oxlintrc.json`) reports no errors and no warnings; warnings fail the script
4. `bun run test` — the unit suite passes
5. `bun run test:platform` — the packed artifact runs under Bun, preserves JSON errors, installs the skill, and exercises binary imports, native apps and administration against a local test server

## Tests

- Unit tests run by default with `bun test`.
- **Integration tests** talk to a live DSS instance and are skipped unless explicitly enabled:
  - `RUN_DATAIKU_INTEGRATION=1` — read-only integration tests (needs `DATAIKU_URL` and `DATAIKU_API_KEY`)
  - `RUN_DATAIKU_INTEGRATION_MUTATING=1` — additionally run mutating tests, which create and delete **scratch** resources
  - Convenience scripts: `bun run test:integration`, `test:integration:mutating`, `test:integration:rigorous`
- Never point mutating tests at a project you care about — use a throwaway instance/project.
- New behavior should ship with a test. Prefer tests that defend real contracts (exit codes, error taxonomy, output shape) over implementation details.

## Agent-navigability eval

`bun run eval:agents` measures how navigable the CLI is for a coding agent. For each case it provisions a throwaway `AGENTEVAL_*` project on an HTTPS trial DSS from the repo `.env` (`DATAIKU_URL`, `DATAIKU_API_KEY`), runs a headless `omp -p` agent in an empty workspace with the selected CLI and its installed skill, verifies the outcome against DSS state and the final answer, then deletes only the recorded project incarnation and temp directory. Unconfirmed creation, interruption or timeout retains the workspace for reconciliation.

Live agent runs require Linux with Landlock and a `setpriv` that supports `--landlock-access`. The runner checks the write policy during skill installation, before creating a DSS project. The agent gets a fresh home and can write only inside its case directory; configure the model provider via the environment, not a saved local login. This limits filesystem writes, not reads or network access. Use a disposable worker and trial account. The installed `dss` CLI, offline tests and `--list` do not require Landlock.

- `bun run eval:agents --list` lists the cases (offline); `--case ID[,ID]`, `--model M`, `--max-time 20m`, and `--keep` (keep the project and temp dirs) select and tune a run.
- To evaluate a package, pass `--dss-bin /absolute/path/to/node_modules/.bin/dss`. The runner checks for a non-stale `dist` build before provisioning, uses that executable for setup, grading and the agent's `PATH`, and reports its version and provenance. The default is the checkout's `bin/dss`. Each headless run has a $5 model cost limit; in-flight requests may finish above it.
- Each run writes `.agent-eval/<runId>/` (gitignored): `report.md` (result table plus a friction list of failed `dss` calls with their error `code`), `report.json`, and a redacted JSONL recording of completed messages. The runner consumes OMP's JSON stream directly and disables raw session files, including on `--keep`. An incomplete stream or an individual event over 64 MiB cannot pass.
- Cases live in `scripts/agent-eval/cases.ts`; the session-log parser is `scripts/agent-eval/session-log.ts`. Treat the friction list as a backlog for CLI discoverability fixes. Run it only against a disposable DSS instance; it needs `omp` on `PATH` and spends model tokens.
- `project-review` gives the agent a broken revenue refresh to diagnose without writing. It checks the failed run, the exact wrong and expected columns, the connection and the observed DSS version, and requires a discussion of compute and licensing.
- `native-app` starts with a classic app template, an existing guide tile, a threshold variable, a Python scenario and managed folders. The assignment is template-only: creating or deleting an app instance fails the case. The grader checks the generated app ID, retained manifest content and resource names and IDs, actual form, scenario and folder references, and absence of webapps. It verifies the fixture script before running it with a changed threshold and checks the downloaded report against the expected orders; a pre-existing report cannot pass.
- The grader checks individual actions inside inline `dss batch --data` calls, including nested batches, and skips plans and dry runs. For `native-app`, a later deletion does not erase an instance creation. A change to the registered instances, an unreadable list, or an operation whose scope cannot be checked (such as a file or stdin batch, `code run`, or `cleanup --apply`) fails the case. Batch and shell-wrapper output cannot authorize instance deletion.
- `business-project` asks for a retention analysis from a raw member export. It checks connected recipes and built data, regional churn metrics, computed quality rules, a trained saved model, a populated dashboard, project documentation and a native report workflow. The downloaded CSV must match the KPI table and its modification time must agree with the successful scenario run. Allow enough time for training, e.g. `bun run eval:agents --case business-project --model deepseek/deepseek-v4-flash --max-time 45m --dss-bin /absolute/path/to/node_modules/.bin/dss`.
- Browser verification is separate. Neither `native-app` nor `business-project` accepts a visual PASS: the agent must distinguish API checks from pending browser checks. `native-app` also requires the generated app ID in the final answer.
- Instance cleanup requires proof of ownership. The runner must observe a standalone successful creation command for this template on the live OMP stream. The generated app must list the exact key, and `app delete-instance --expect-project-incarnation` rechecks the creation receipt's `projectIncarnationHash`. A saved recording, a project that merely appeared after setup, or a mixed shell command cannot authorize deletion. Missing or ambiguous evidence, an unreadable instance list, or a failed deletion retains the template for manual reconciliation. Previews and definitive `CREATE_FAILED` rejections do not count as creations. Resolve any dependents before manually removing a retained `AGENTEVAL_NATIVE_APP_*` project. When setup confirmed its identity, `report.json` includes the retained template's original `projectIncarnationHash` for that check.
- Test the graders and cleanup without credentials or network access: `bun --no-env-file test tests/agent-eval*.test.ts`.

### Compare agent efficiency

Rescore recorded attempts together, without calling DSS or modifying reports:

```bash
bun --no-env-file scripts/agent-eval/efficiency.ts --format markdown .agent-eval/RUN1 .agent-eval/RUN2
```

Default output is JSON. Compare the same cases, model and limits. Include failed attempts:
cost and turns per completed task divide the total across attempts by the number of successes.
Missing measurements are not zero. The `o200k_base` count covers all recorded tool-result text,
including local files and shell processing. It is not the provider's billable input. Model wall
time includes network and streaming; DSS wait is the remaining time until a tool running `dss`
returns, not server execution time. Overlapping waits count once. Hidden reasoning time is unknown.

Discovery counts turns using search, docs or command metadata. Recovery counts tool-using
turns immediately following observed errors. Evidence milestones measure extra turns before the
final answer, not whether that answer passes. Use `--connection NAME` to pin the managed
connection for a review. For tasks without automatic evidence, pass `--annotations FILE`
with `{"version":1,"required":{"native-app":["verified-save"]},"marks":[{"case":"native-app","run":"RUN1","milestone":"verified-save","turn":8,"quote":"…"}]}`.
Use a non-sensitive, exact excerpt from the scoped DSS result, not a command argument. Turn
numbers start at one. Annotations cannot override automatic milestones or authorize cleanup.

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
