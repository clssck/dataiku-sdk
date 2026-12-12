# Test a classic app instance

<directives>

**Separate authorization:** A classic app instance is a separate project. Permission to edit a template does not authorize creating, modifying or deleting a test project. For template-only work, stop after [manifest verification](app-development.md) and report instance/UI tests not run. Do not write an instance manifest; it is read-only. See [releases](app-releases.md) for successor projects.

**Separate proof:** CLI calls below simulate the form, run button, and download tile. Success proves the backend workflow on the instance, not UI rendering or click behavior.

</directives>

## Exercise an authorized disposable instance

Use `APP_ID` from the saved template's verification receipt or a fresh `app manifest-snapshot`; it is the manifest `id`, not necessarily the project key. Omit a target key to let the command generate one. Use a fresh directory, a ledger only for this session and exact argv plans ([write rules](mutations.md)). Stop at the first failure.

```bash
: "${APP_ID:?set the app id from the template}"
dss commands run --fields app.create-instance,variable.set,scenario.run
create=(dss app create-instance "$APP_ID" --data '{}' --wait --record-cleanup cleanup.jsonl)
"${create[@]}" --plan
"${create[@]}" --output instance.json
INSTANCE=$(jq -er 'select(.success == true) | .projectKey | strings | select(length > 0)' instance.json)
```

Continue only with a successful create and nonempty `INSTANCE`. Ambiguous create (`INDETERMINATE`) → stop; there is no cleanup entry. Follow `recoveryCommands` (e.g. `dss app instances "$APP_ID"`); never guess a project to delete.

For the [Designer example](app-setup.md), resolve the folder in the **instance** before testing:

```bash
set -o pipefail
IFOLDER=$(dss folder list --project-key "$INSTANCE" | jq -er '
  [.[] | select(.name == "Designer results") | .id] | select(length == 1) | .[0] | strings | select(length > 0)')
form=(dss variable set --standard '{"designer_name":"Grace"}' --project-key "$INSTANCE")
"${form[@]}" --plan
"${form[@]}"
run=(dss scenario run DESIGNER_RUN --wait --timeout 120000 --project-key "$INSTANCE")
"${run[@]}" --plan
"${run[@]}" --output run.json
jq -e '.success == true' run.json
dss folder download "$IFOLDER" result.json ./result.json --project-key "$INSTANCE"
jq -e '. == {name:"Grace",message:"Hello Grace"}' result.json
```

**Exit:** Both `jq -e` assertions pass. On a failed run, use `dss scenario get-run DESIGNER_RUN --project-key "$INSTANCE"`; on timeout, check the existing run before starting another.

**Cleanup:** `dss cleanup --file cleanup.jsonl` previews deletion. With explicit authorization, add `--apply` only to this session's reviewed ledger. If browser testing is authorized, keep the instance until it finishes.

## Verify in the browser

API keys reach public REST only. A person or a browser signed in through the normal DSS login must operate the actual form, run button and download tile. Report UI status as untested until those actions and their results are observed in the browser; never substitute CLI simulation for that evidence.
