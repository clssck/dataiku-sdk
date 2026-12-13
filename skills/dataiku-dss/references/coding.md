# Coding, Git, libraries

- Managed outputs: `dataset create-managed`, not `UploadedFiles`; verify `dataset info`.
- Git: UAT=`create-branch --duplicate-project`; pull=rebase; checkout=switch. DSS remote rules, SSH/server credentials, `--password-env`, `future-wait`.
- `lib/`: `project-library`. External: `project-git list-libraries`. `get-bytes` → `diff` → `put --expect-sha256 HASH`; create `--if-not-exists`. No traversal.
- `code run --file`: `--keep` or timeout retains `scenarioId`. Follow `details.result.next` before retrying or deleting. `outputTruncated`: raise `--max-log-bytes`.
- Inspect/diff/backup before `recipe run --dry-run`. `recipe set-payload NAME --old TEXT --new TEXT` (unique or `--all`). SparkR downloads: `.R`.
- `recipe create`: grouping `--group-by --aggregate` (`first` needs ordering); prepare `--rename --formula --filter`; `--build` runs it. Other visual recipes lack published schemas: template via `recipe get-payload` (JSON; `--output FILE` preserves bytes). Join `MANUAL`: top-level `selectedColumns: [{name, table, alias?}]`, table=input index. DSS computed columns: H2 `SQL` concat `||`, not GREL `+`.
- Notebook saves return hashes; guard with `--expect-hash`. DELETE clears outputs; `unload-jupyter --all` deletes sessions.
- Inspect code-env definitions/logs before updates. Guard webapp/API settings: `--expect-hash`. `exact:false`: check live `--dry-run`.
- `dss plugin`: create-dev, move-to-dev, contents-put, push/pull. DSS UI: notebook execution/checkpoints, webapp/API deletion.
