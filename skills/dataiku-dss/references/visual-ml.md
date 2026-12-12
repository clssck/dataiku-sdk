# Inspect, edit and evaluate Visual ML

**Read first.** Set `P`, `A` and `T` to the authorized project key, analysis ID and ML task ID. In Bash with `jq`, stop on error and use a private, fresh directory.

```bash
set -euo pipefail
dss ml-task settings-summary "$A" "$T" --project-key "$P"
```

Check the target, `features` by role, enabled algorithms and split. Each role shows at most 20 names; `truncated` means absence from that list proves nothing. Do not feed a summary back to DSS.

## Exclude an identifier from a prediction task

**Only when editing.** `set-settings` replaces the entire document. Obtain the raw settings once. The example changes only an existing input column called `customer_id` on a task using `preprocessing.per_feature`; adjust the path from the summary's `hint` if DSS uses `perFeature` instead. For algorithms change only existing `.enabled` booleans, e.g. `.modeling.random_forest_classification.enabled`.

```bash
dss commands run --fields ml-task.set-settings,ml-task.train
dss ml-task get-settings "$A" "$T" --project-key "$P" --output original.json
jq -e --arg col customer_id '
  select(.targetVariable != $col and .preprocessing.per_feature[$col].role == "INPUT")
  | .preprocessing.per_feature[$col].role = "REJECT"
' original.json > settings.json
save=(ml-task set-settings "$A" "$T" --project-key "$P" --data-file settings.json)
dss "${save[@]}" --plan
```

**Apply only with authorization**, with no intervening edits. Check the planned project and task. The plan fingerprints the replacement with `settingsHash`; it does not display the full settings or compare them with DSS. Check `REJECT`, target, split and algorithms before training. Stop if anything else changed.

```bash
dss "${save[@]}"
dss ml-task settings-summary "$A" "$T" --project-key "$P"
train=(ml-task train "$A" "$T" --project-key "$P" --wait --timeout 600000)
dss "${train[@]}" --plan
```

## Compare completed candidates

With authorization for compute, apply `dss "${train[@]}"` once. On timeout, check `ml-task status` rather than resubmitting. On completion use the `next` evaluation argv for that session. For an existing run, pass full model IDs:

```bash
dss ml-task evaluate "$A" "$T" --model-ids "$ID1,$ID2" --project-key "$P"
```

`evaluate` reads existing results; it never scores new rows. Without IDs it inspects up to ten candidates in DSS order. Compare `auc` only for matching targets and comparable held-out splits. Check `features`, `split`, `aucSource` and `notes`; missing AUC is not zero. Equal row counts alone do not prove identical test rows. Use `model-details` for missing evidence, not for routine comparison. Deployment needs separate authorization.
