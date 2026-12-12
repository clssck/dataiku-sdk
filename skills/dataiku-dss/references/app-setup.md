# Set up a classic app template

<directives>

**Scope:** Use an owned disposable project with authorization to convert it and create backing objects. For an existing template, skip conversion; reuse objects that already satisfy the tile references. This procedure never creates an app instance or a webapp. Discover each write, plan exact argv and apply separately ([write rules](mutations.md)). Stop on failures.

</directives>

## Convert the project

`project settings-set` deep-merges; keep all other settings. Use the actual project key.

```bash
P=MY_APP
dss commands run --fields project.settings-set
convert=(dss project settings-set --project-key "$P" --data '{"projectAppType":"APP_TEMPLATE"}')
"${convert[@]}" --plan
"${convert[@]}"
dss project settings-get --project-key "$P" --fields projectAppType
```

Proceed only when `projectAppType` is `APP_TEMPLATE`.

## Create the backing variable, folder and scenario

The form edits `designer_name`; scenario `DESIGNER_RUN` writes `result.json` to the managed folder. The variable write merges, so never add `--replace`. The folder id is generated, not the name. If `--connection` is omitted, `folder create` picks a writable connection.

```bash
dss commands run --fields variable.set,folder.create,scenario.create,scenario.update,scenario.payload-set
form=(dss variable set --standard '{"designer_name":"Ada"}' --project-key "$P")
"${form[@]}" --plan
"${form[@]}"
folder=(dss folder create --name 'Designer results' --project-key "$P")
"${folder[@]}" --plan
"${folder[@]}" --output folder.json
FOLDER_ID=$(jq -er '.id | strings | select(length > 0)' folder.json)
create=(dss scenario create DESIGNER_RUN 'Generate Designer result' --type custom_python --project-key "$P")
"${create[@]}" --plan
"${create[@]}"
update=(dss scenario update DESIGNER_RUN --data '{"params":{"envSelection":{"envMode":"INHERIT"}}}' --project-key "$P")
"${update[@]}" --plan
"${update[@]}"
jq -n --arg f "${FOLDER_ID:?set the managed folder id}" '{extension:"py",script:(
  "import dataiku,json\nname=dataiku.get_custom_variables()[\"designer_name\"]\nwith dataiku.Folder(" + ($f | @json) + ").get_writer(\"result.json\") as w:\n    w.write(json.dumps(dict(name=name,message=\"Hello \"+name)).encode(\"utf-8\"))\n"
)}' > payload.json
payload=(dss scenario payload-set DESIGNER_RUN --data-file payload.json --project-key "$P")
"${payload[@]}" --plan
"${payload[@]}"
```

**Exit:** `FOLDER_ID` is nonempty and the scenario payload save succeeded. Keep `P` and `FOLDER_ID` for [template editing](app-development.md); the editor's live preview validates all three backing references. Set up in a disposable project so rollback does not require guessing prior settings or variables. Restoring a manifest does not undo these writes.
