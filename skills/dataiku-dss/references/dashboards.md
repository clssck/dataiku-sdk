# Build a live dataset dashboard

Use a `dataset_table` insight, not a screenshot or PDF. The insight and dashboard must share a project; unqualified `datasetSmartName: "orders"` means the `orders` dataset in that project.

## Verify the dataset and plan the insight

**Project:** Replace `ANALYTICS` with the exact authorized project key. Run these blocks in order in the same Bash session with `jq`; stop on errors. Review each plan before running its apply block, and apply only with authorization.

```bash
set -euo pipefail
P=ANALYTICS
dss commands run --fields insight.create,dashboard.create
dss dataset get orders --project-key "$P" --fields name | jq -e '.name == "orders"'
insight=(insight create --name 'Orders table' --type dataset_table
  --params '{"datasetSmartName":"orders"}' --listed=true --project-key "$P" --if-not-exists)
dss "${insight[@]}" --plan
```

## Apply the insight and plan the dashboard

**Reuse only a match:** `--if-not-exists` matches names, not definitions. Use `.created` (new) or `.skipped` (existing) as the ID and check the definition before using it. Do not overwrite a mismatch.

```bash
result=$(dss "${insight[@]}")
I=$(jq -er '.created // .skipped | strings | select(length > 0)' <<<"$result")
T=$(dss insight get "$I" --project-key "$P" --fields id,type,params |
  jq -er --arg id "$I" 'select(.id == $id and .type == "dataset_table" and .params.datasetSmartName == "orders") | .type')
settings=$(jq -cn --arg id "$I" --arg type "$T" '{pages:[{id:"page1",grid:{tiles:[
  {tileType:"INSIGHT",insightId:$id,insightType:$type,box:{left:0,top:0,width:6,height:6}}
]}}]}')
board=(dashboard create --name 'Orders dashboard' --listed=true --project-key "$P"
  --data "$settings" --if-not-exists)
dss "${board[@]}" --plan
```

## Apply the dashboard and verify the link

```bash
result=$(dss "${board[@]}")
D=$(jq -er '.created // .skipped | strings | select(length > 0)' <<<"$result")
dss dashboard get "$D" --project-key "$P" --fields id,pages |
  jq -e --arg d "$D" --arg i "$I" --arg t "$T" '
    .id == $d and any(.pages[]? | select(.id == "page1") | .grid.tiles[]?;
      .tileType == "INSIGHT" and .insightId == $i and .insightType == $t
      and (.box | [.left,.top,.width,.height]) == [0,0,6,6])'
```

**Evidence:** `true` verifies saved page/grid metadata, not visual rendering, row contents, or viewer permissions. Report the project key and dashboard ID.

## Chart tiles

Create a chart insight from `insight.create`'s `examplePayload`; DSS fills the rest of `def`, saving unknown values as `null`.
