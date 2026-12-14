# Visual recipes

- Types: `dss recipe list-types` (offline) lists every DSS type name (`generate_features`, `extract_failed_rows`, `sampling`, `topn`, `vstack`, `fuzzyjoin`, ...) and the payload fields DSS reads. `create` rejects unknown types with suggestions.
- DSS stores any visual payload but ignores unknown fields. `set-payload` and `update` refuse fields DSS would ignore or fail on (`payloadIssues`) unless `--force`; after the write, `droppedFields` lists fields DSS did not keep. `update` fields go under `recipe`.
- `create` returns `buildable:false` with `payloadIssues` when the created payload cannot build yet.

```text
dss recipe create --type pivot --input orders --output by_cat --pivot-on cat --group-by region --aggregate amount:sum --pivot-values TOP_N:20 --build
dss recipe create --type split --input orders --output part_a,part_b --build
dss recipe create --type fuzzyjoin --input orders,ref --output fz --fuzzy-on cat=cat_name --fuzzy-distance DAMERAU_LEVENSHTEIN
```

- Pivot: `--pivot-values` is `TOP_N[:N]` (default 20), `AT_LEAST_N_OCC:N`, `NO_LIMIT` or `EXPLICIT:V1,V2`. Output columns are computed by the first build, so `update-schema` before it fails non-retryably; build instead.
- Split: `--output A,B` creates both outputs with `mode` RANDOM. Change `mode` and its list (`randomSplits`, `valueSplits`, `filterSplits`, ...) with `set-payload`.
- Fuzzy join: `--fuzzy-on COL` (same name both sides) or `LEFT_COL=RIGHT_COL`. DSS stores DAMERAU_LEVENSHTEIN as `LEVENSHTEIN`.
- Window: `partitioningColumns` string list, `orders[]`. Top N: `keys` are strings. Shell: `recipe.params.pipeIn` / `pipeOut` are dataset names, set by `create`.
- A failed `create` deletes the recipe and datasets it made; `details.createdRecipeDeleted` and `createdDatasetsDeleted` report it.
