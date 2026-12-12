# Edit a classic app template

<directives>

**Scope:** Authorized, owned `APP_TEMPLATE` only; use a disposable copy of shared/production projects. See [setup](app-setup.md). Classic instances are read-only; `business-app` is separate. Use native tiles, not webapps, custom HTML or private endpoints ([releases](app-releases.md)).

**Template-only:** Stop after a verified save. Report the generated app ID, API reference checks and manifest readback from the receipt, without fetching them again. Say explicitly that browser rendering and interactions remain untested. [Instance testing](app-testing.md) needs separate permission.

</directives>

| Native tile | Fields | Verified reference |
| --- | --- | --- |
| `PROJECT_VARIABLES_EDIT` | `behavior: "MODAL"`, `params: [{name,label,type}]` | `params[].name` is a project variable |
| `SCENARIO_RUN` | `scenarioId`, `buttonText` | Scenario id |
| `DOWNLOAD_MANAGED_FOLDER_FILE` | `folderId`, `itemPath` | Managed folder id, not its name |

Other tile types and their `config`/`params` are opaque to reference validation. Copy a tile DSS produced; never guess type names.

## Add a workflow without replacing existing tiles

<procedure>

1. **Snapshot once.** Set `P` to the template key, `FOLDER_ID` to the managed folder ID (`dss folder list --project-key "$P"`). Substitute your existing scenario ID, variable and output path below. Use a fresh directory, stop on failure, and keep the baseline for rollback.

   ```bash
   dss app manifest-snapshot --project-key "$P" --output baseline.json
   H=$(jq -er 'select(.projectAppType == "APP_TEMPLATE") | .manifestHash' baseline.json)
   APP_ID=$(jq -er '.appId | strings | select(length > 0)' baseline.json)
   ```

   `APP_ID` is the manifest `id`, not necessarily `$P`. Never refresh the hash alone.
2. **Append a section** to `.manifest`; leave existing sections, tiles and unknown keys intact.

   ```bash
   jq -e --arg sc DESIGNER_RUN --arg f "${FOLDER_ID:?set the managed folder id}" '
     .manifest | if any(.homepageSections[]?.tiles[]?; .scenarioId == $sc)
     then error("Scenario already wired: inspect the existing tiles") else
     .homepageSections += [{tiles:[
       {type:"PROJECT_VARIABLES_EDIT",behavior:"MODAL",params:[{name:"designer_name",label:"Name",type:"STRING"}]},
       {type:"SCENARIO_RUN",scenarioId:$sc,buttonText:"Generate result"},
       {type:"DOWNLOAD_MANAGED_FOLDER_FILE",folderId:$f,itemPath:"result.json"}]}] end
   ' baseline.json > manifest.next.json
   ```
3. **Plan, then preview and validate.** `--dry-run` validates the same references as apply. For standalone validation, `dss app validate-manifest --data-file manifest.next.json --project-key "$P"` must return `valid:true` and empty `errors`.

   ```bash
   dss commands run --fields app.save-instance-manifest
   save=(dss app save-instance-manifest --project-key "$P" --expect-hash "$H" --data-file manifest.next.json)
   "${save[@]}" --plan
   "${save[@]}" --dry-run --output preview.json
   jq '{differences, normalizedFields, checks: .verification.checks}' preview.json
   jq -e '[.verification.checks[] | select(.status == "ok") | .kind] | sort == ["folder","scenario","variable"]' preview.json
   ```

   Require only intended differences and all three checks `ok` (`skipped` is not a pass). Add only `tiles` to new sections: DSS 15.3 drops `title` and `description`; losing `description` fails verification.
4. **Apply once** with [authorization](mutations.md), same file and hash. The receipt already includes readback evidence; keep it.

   ```bash
   "${save[@]}" --output receipt.json
   jq -e --arg id "$APP_ID" '
     .outcome == "persisted" and .persisted and .putAttempts == 1 and
     (.afterHash | type == "string") and .verification.verified and .verification.appId == $id and
     ([.verification.checks[] | select(.status == "ok") | .kind] | sort == ["folder","scenario","variable"])
   ' receipt.json
   ```

</procedure>

| Outcome | Action |
| --- | --- |
| `persisted` | Readback matches the submission except `omittedFields` (root project identity) and `normalizedFields` (observed DSS rewrites). Untouched tiles and unknown keys survive. `afterHash` may differ from `desiredHash`; `verification.checks` are pre-write checks. |
| `unchanged` / `dry-run` | No PUT. `verified:true` on `unchanged` describes a matching live read, not a save. |
| `indeterminate` | **STOP.** One PUT may still land. Take a fresh snapshot; compare with `desiredHash` and inspect known rewrites. Seeing `beforeHash` does not exclude an in-flight write. Never retry until the prior write is known terminal and ineffective. |
| `validation_failed` | Fix invalid references. For stale `expectedHash`/`actualHash` or mismatching readback, rebase on a fresh snapshot and replan; `--expect-hash` is not a lock. |

**Rollback:** With authorization, snapshot again. Restore `baseline.json`'s `.manifest` only if the current hash equals the receipt's `afterHash`; otherwise reverse only your edits on the fresh document. Use the paired fresh hash and the same plan → preview → apply → verify sequence. Instances and backing objects are unaffected.

## Edit one tile

Take a fresh snapshot and inspect `manifest.homepageSections[section].tiles[index]` (zero-based) before every edit. A new hash does not make an old index safe.

| Action | JSON body |
| --- | --- |
| `tile-add` | `{"section":0,"tile":{"type":"SCENARIO_RUN","scenarioId":"DESIGNER_RUN","buttonText":"Run"}}` |
| `tile-update` | `{"section":0,"index":1,"patch":{"buttonText":"Run again"}}` |
| `tile-move` | `{"section":0,"index":1,"toSection":0,"toIndex":0}` |
| `tile-remove` | `{"section":0,"index":1}` |

Add appends by default; `section` equal to the section count appends a section. Move uses the final position. Update replaces only named fields; remove keeps the section. Independent examples:

```bash
dss commands run --fields app.tile-update
edit=(dss app tile-update --project-key "$P" --expect-hash "$H" --data '{"section":0,"index":1,"patch":{"buttonText":"Run again"}}')
"${edit[@]}" --plan
"${edit[@]}" --dry-run
```

Apply the same command without `--dry-run` only after review and authorization. Use the same receipt and outcome rules; require `ok` for the relevant reference kinds.
