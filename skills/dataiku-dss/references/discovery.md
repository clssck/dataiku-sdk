# Discovery and output

## Contract

- Stdout: one JSON value (line-wrapped past 760 bytes; `DSS_PRETTY=0` forces one line); void success: `{ok:true}`. Even `--help`/`-h` is JSON.
- Dispatch/runtime failure: stdout error object (`type:"error"`, `error`, `code`, `category`, `exitCode`; `projectKey` when resolved), nonzero exit. `doctor`/`batch`/`cleanup` failures instead return direct result objects; inspect exit code and fields.
- Stderr: JSONL diagnostics only; `type:"warning"` / `type:"trace"` for warnings / `--verbose` HTTP traces, flushed before success or failure output.
- Exits: 0 success, 1 usage/configuration, 2 DSS/internal/permission-or-environment, 3 transient/retryable DSS error, 4 failed long-running result/assertion.
- Recipe payload stdout: JSON string for code, JSON value for visual recipes (JSON payloads). With `--output PATH`: exact bytes to file, JSON string equal to `PATH` on stdout.
- General `--fields a,b,c`: object projection, element-wise for object arrays. Dotted paths traverse nested objects; missing fields become `null`; strings/scalars pass through.
- `--output PATH` (`-o`), any command without its own: the result (after `--fields`) goes to PATH, stdout is `{"path","bytes"}`; errors write nothing. In a batch: on `dss batch` only.
- Compact by default: `*.list` (ids, kind, next-step fields such as recipe `inputs`/`outputs`), `job get` (no log tail), `dataset get`/`info`, `project get`, `scenario get-run`/`last-runs`; `--full`/`--fields` use DSS objects. Lists: `--contains TEXT` filters ids; `--limit N` caps (`list_truncated` warning).
- Update `--dry-run`: `changes` (`path`, `before`, `after`; long text as a `diff`), `changeCount`; `[]` means no-op. `--fields current,next` returns the objects.

## Discovery

```text
dss agent contract --fields commands.actions.dataset,commands.actions.recipe
dss dataset --help
dss dataset preview --help
dss commands run --contains "propagate schema"
dss commands run --fields dataset.create,dataset.update
dss commands run --fields dataset.create --full
dss agent contract --fields protocol,agentContractVersion,cli,stdio,planning,compatibility
```

Ask for names first: `--help` lists resources, `RESOURCE --help` its actions; `RESOURCE ACTION --help` returns one compact entry without running it. Batch names via `commands.actions.RESOURCE`. `--contains` searches concepts (top five). Look up shared flags once in `commands.globalFlags`.

`commands run --fields RESOURCE.ACTION` returns usage, description, examples, side effects, JSON inputs and non-default facts (risk, dry-run, cleanup). Commas batch paths; keys echo selectors. `--full` or `.FIELD` (e.g. `.schemas.argv`) gives details. Unknown selectors alongside valid ones trigger `unknown_fields` with suggestions. Invalid commands and flags exit 1 with recovery guidance. Reserve `commands run --output PATH` (whole registry, `{"path":"PATH"}` on stdout) for tooling, not exploration.
