# Application development

Author a classic Dataiku Application (a project turned into an app template). Use guarded tile edits for individual changes or one full-manifest replacement for a group of related edits. Verify persistence, then test the workflow separately.

| Allowed | Forbidden → substitute |
| --- | --- |
| `project settings-set` on a project you own; `app tile-*` or `save-instance-manifest` on the template | Converting shared or production projects → a disposable copy |
| Native tiles `PROJECT_VARIABLES_EDIT`, `SCENARIO_RUN`, `DOWNLOAD_MANAGED_FOLDER_FILE` | Webapps, plugin webapps, custom HTML → manifest tiles |
| `app create-instance --record-cleanup` and `dss cleanup` only for separately authorized test projects | Private publish/recreate/rename/UI-click endpoints → see [app-releases.md](app-releases.md) |
| Driving a disposable instance with `variable set`, `scenario run`, `folder download` | Writing an instance manifest (read-only) → edit the template, create a new instance |

**Business Apps are different** from classic apps: they live in the `business-app` namespace (`dss business-app get|instances|create-instance`, plus `app business-app-instance-permissions`) and the DSS UI. Nothing here applies to them; NEVER convert one request into the other.

**Authorization.** Every write below (convert, create objects, save manifest, create/delete instance) needs the user's go-ahead for that project; run exact argv with `--plan` first, per [mutations.md](mutations.md). `--apply` of cleanup deletes a project: apply it only to the ledger this session created, after previewing it.

**The CLI is a test harness, not the user.** In the finished app, users click the form, run button, and download tile in the browser. `variable set`, `scenario run`, and `folder download` only simulate those actions to check the wiring. NEVER report them as UI verification.

## Tiles

| Tile | Required fields | Reference DSS checks |
| --- | --- | --- |
| `PROJECT_VARIABLES_EDIT` | `behavior` (`MODAL`), `params[]` of `{name,label,type}` | `params[].name` is a project variable |
| `SCENARIO_RUN` | `scenarioId`, `buttonText` | `scenarioId` is a scenario id |
| `DOWNLOAD_MANAGED_FOLDER_FILE` | `folderId`, `itemPath` | `folderId` is a managed-folder id (not its name) |

`validate-manifest` and `save-instance-manifest` check those references against the template project and reject unknown ones. `config` and `params` on other tile types are opaque. Other tile types (`TEXT_DISPLAY`, `DATASET_LINK`, `DOWNLOAD_DATASET`, …): copy a tile DSS produced; NEVER guess names.

## Editing one tile

Read `app instance-manifest` and capture its hash as in step 3 below. Inspect `homepageSections[section].tiles[index]` **before** editing; positions start at zero. Select one operation:

| Action | JSON body |
| --- | --- |
| `tile-add` | `{"section":0,"tile":{"type":"SCENARIO_RUN","scenarioId":"DESIGNER_RUN","buttonText":"Run"}}` |
| `tile-update` | `{"section":0,"index":1,"patch":{"buttonText":"Run again"}}` |
| `tile-move` | `{"section":0,"index":1,"toSection":0,"toIndex":0}` |
| `tile-remove` | `{"section":0,"index":1}` |

Add appends unless `index` is given; `section` equal to the section count creates a final section. Move uses the **final** position. Patch only the named fields; removal affects just the selected tile. These are independent examples, not a sequence.

```sh
dss commands run --fields app.tile-update
EDIT='{"section":0,"index":1,"patch":{"buttonText":"Run again"}}'
dss app tile-update --project-key "$P" --expect-hash "$H" --data "$EDIT" --plan
dss app tile-update --project-key "$P" --expect-hash "$H" --data "$EDIT" --dry-run
```

The offline plan cannot know the current tiles. If the live diff matches your intent, apply the same command without `--dry-run`. Follow step 6 for outcomes. Read back the manifest and confirm that only the requested change landed. Repeat step 3 before **each** new edit; never apply an old index with a refreshed hash.

## Authoring loop

<procedure>

1. **Make the template.** Fetch `project.settings-set` first (`dss commands run --fields project.settings-set`). It deep-merges, so other settings survive:

   ```bash
   P=MY_APP
   dss project settings-set --data '{"projectAppType":"APP_TEMPLATE"}' --project-key $P --plan
   dss project settings-set --data '{"projectAppType":"APP_TEMPLATE"}' --project-key $P
   dss project settings-get --project-key $P --fields projectAppType
   ```

   Exit: `projectAppType` is `APP_TEMPLATE`.
2. **Create the backing objects.** Tiles use ids, not names. The scenario id is yours; the folder id is generated. `variable set` merges into existing variables (never add `--replace`; it drops the others):

   ```bash
   dss variable set --standard '{"designer_name":"Ada"}' --project-key $P --plan
   dss variable set --standard '{"designer_name":"Ada"}' --project-key $P
   dss folder create --name "Designer results" --project-key $P --plan
   FOLDER_ID=$(dss folder create --name "Designer results" --project-key $P | jq -r .id)
   dss scenario create DESIGNER_RUN "Generate Designer result" --type custom_python --project-key $P
   dss scenario update DESIGNER_RUN --data '{"params":{"envSelection":{"envMode":"INHERIT"}}}' --project-key $P
   jq -n --arg f "$FOLDER_ID" '{extension:"py",script:("import dataiku,json\nname=dataiku.get_custom_variables()[\"designer_name\"]\nwith dataiku.Folder(\"" + $f + "\").get_writer(\"result.json\") as w:\n    w.write(json.dumps(dict(name=name,message=\"Hello \"+name)).encode(\"utf-8\"))\n")}' > payload.json
   dss scenario payload-set DESIGNER_RUN --data-file payload.json --project-key $P
   ```

   The scenario reads the form variable and writes the file the download tile points at. `folder create` picks a writable connection when `--connection` is omitted. Exit: `FOLDER_ID` is non-empty; `dss folder list --project-key $P` shows it.
3. **Take one consistent baseline.** The hash, the document, and the app id MUST come from the same state. Read the hash, then the document, then prove the document is the one that hash describes (`validate-manifest` reports the hash of the document you submit):

   ```bash
   H=$(dss app manifest-version --project-key $P | jq -r .manifestHash)
   dss app instance-manifest --project-key $P --output manifest.json
   HDOC=$(dss app validate-manifest --data-file manifest.json --project-key $P | jq -r .manifestHash)
   test "$H" = "$HDOC" || echo "BASELINE MISMATCH: re-run this step"
   APP_ID=$(jq -r .id manifest.json); test -n "$APP_ID" && test "$APP_ID" != null
   ```

   Any mismatch → discard `manifest.json` and `H` and repeat the whole step. NEVER refresh `H` alone after the document may have changed, and NEVER pair a hash with a document read at another time. The app id is the manifest `id` (DSS generates it; it need not equal the project key).
4. **Add the three tiles to the full document.** Everything else stays in the document structurally unchanged, including unknown keys and tiles you did not create; the section is appended only when `DESIGNER_RUN` is not already wired (re-running is a no-op):

   ```bash
   jq --arg sc DESIGNER_RUN --arg f "$FOLDER_ID" '
     if any(.homepageSections[]?.tiles[]?; .scenarioId == $sc) then . else
     .homepageSections = ((.homepageSections // []) + [{tiles:[
       {type:"PROJECT_VARIABLES_EDIT", behavior:"MODAL", params:[{name:"designer_name", label:"Name", type:"STRING"}]},
       {type:"SCENARIO_RUN", scenarioId:$sc, buttonText:"Generate result"},
       {type:"DOWNLOAD_MANAGED_FOLDER_FILE", folderId:$f, itemPath:"result.json"}]}]) end' \
     manifest.json > manifest.next.json
   ```
5. **Validate.** `valid` MUST be `true`, `errors` empty, and the `scenario`, `folder`, `variable` entries in `checks` MUST have `status` `ok`; `skipped` is not a pass:

   ```bash
   dss app validate-manifest --data-file manifest.next.json --project-key $P
   ```
6. **Guarded apply.** Dry-run, inspect `differences` (only your additions), then apply the same file with the same `H` from step 3 (plan first):

   ```bash
   dss app save-instance-manifest --data-file manifest.next.json --project-key $P --expect-hash $H --dry-run
   dss app save-instance-manifest --data-file manifest.next.json --project-key $P --expect-hash $H --plan
   dss app save-instance-manifest --data-file manifest.next.json --project-key $P --expect-hash $H
   ```

   Result fields: `outcome`, `persisted`, `changed`, `beforeHash`, `desiredHash`, `afterHash`, `differences[]`, `putAttempts`. Act on `outcome`:
   - `persisted` (`persisted:true`, `afterHash` set) → continue.
   - `unchanged` or `dry-run` → nothing was written (`putAttempts:0`).
   - `indeterminate` (`persisted:null`, `error` present) → **STOP.** The one PUT may still land. Re-read the full manifest and `app manifest-version`; `desiredHash` confirms persistence. Even `beforeHash` cannot exclude an in-flight write. Do not retry until the previous request is known terminal and ineffective.
   - Error `validation_failed` with `expectedHash`/`actualHash` (stale hash), or "did not persist" → someone changed the manifest, or DSS rewrote it. Start over at step 3 so the hash and the document are re-read together and step 4 is redone on the new document; never force it. `--expect-hash` is a stale-read check, not a lock.
7. **Read back.** Check the three tiles landed and everything you did not touch survived:

   ```bash
   dss app instance-manifest --project-key $P --output manifest.readback.json
   jq '[.homepageSections[].tiles[].type]' manifest.readback.json
   jq -e --slurpfile o manifest.json '([.homepageSections[]?.tiles[]?]) as $new | all($o[0].homepageSections[]?.tiles[]?; . as $t | $new | index([$t]) != null)' manifest.readback.json
   jq -e --slurpfile o manifest.json 'del(.homepageSections) == ($o[0] | del(.homepageSections))' manifest.readback.json
   ```

   Exit: the three types are listed with the ids from step 2, and both `jq -e` checks print `true`. Add only `tiles` to new sections: DSS 15.3 drops `title` and `description`, and a lost description fails the save check. Inspect `normalizedFields` for defaults such as `envSelection.envMode: INHERIT` and `allowDuplicates: true` on string parameters. Use the actual readback and its hash for the next edit.
8. **Optional instance test.** An app instance is a separate DSS project. Permission to edit a template does **not** authorize creating one. For a template-only assignment, stop after readback and report the instance test as not run. Otherwise, with explicit permission to create a disposable project, let DSS generate its key. Continue only after a successful creation with a nonempty `projectKey`:

   ```bash
   dss app create-instance "$APP_ID" --data '{}' --wait --record-cleanup cleanup.jsonl --plan
   dss app create-instance "$APP_ID" --data '{}' --wait --record-cleanup cleanup.jsonl > instance.json
   INSTANCE=$(jq -er 'select(.success == true) | .projectKey | strings | select(length > 0)' instance.json)
   IFOLDER=$(dss folder list --project-key $INSTANCE | jq -r '.[] | select(.name=="Designer results") | .id'); test -n "$IFOLDER"
   dss variable set --standard '{"designer_name":"Grace"}' --project-key $INSTANCE      # form edit
   dss scenario run DESIGNER_RUN --wait --timeout 120000 --project-key $INSTANCE         # run button
   dss folder download "$IFOLDER" result.json ./result.json --project-key $INSTANCE      # download tile
   jq -e '. == {name:"Grace",message:"Hello Grace"}' result.json
   ```

   Exit: the run's `success` is `true` and the last command prints `true`. Failed run → `dss scenario get-run DESIGNER_RUN --project-key $INSTANCE`. Cleanup: `dss cleanup --file cleanup.jsonl` previews; with the user's authorization add `--apply` to delete only what that ledger recorded. An ambiguous create (`INDETERMINATE`) records no cleanup entry: follow its `recoveryCommands` (`dss app instances "$APP_ID"`), never delete by guess.
9. **UI check (separate auth).** API keys reach public REST only. Form, button, and download tile rendering need a person or browser signed in through the normal DSS login. Report UI as pending until each tile has been clicked there.

</procedure>

## Checklist

- Every write was planned (`--plan`) and authorized; cleanup `--apply` was previewed and limited to this session's ledger.
- `APP_ID` is the manifest `id`; the template shows `APP_TEMPLATE`; `variable set` never used `--replace`.
- `H` and `manifest.json` were read together and `validate-manifest` hash equalled `H`; a mismatch triggered a full re-read, never a hash-only refresh.
- `validate-manifest`: `valid:true`, scenario/folder/variable checks `ok`.
- Apply was dry-run first with `--expect-hash`; `outcome` was `persisted`; `indeterminate` was stopped on, not retried.
- Read-back has the three tile types with the right ids; prior tiles and non-homepage keys unchanged.
- Instance test: either not authorized and skipped, or an authorized disposable instance produced the expected download after a variable change and scenario run.
- UI status is reported as pending/separate; no webapp, publish, or Business App call was made.
