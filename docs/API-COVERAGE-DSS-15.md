# DSS 15 REST API coverage matrix

Complete inventory of the official DSS 15 REST API (every operation entry on the official REST reference page), mapped to the SDK resource methods and CLI actions in this repository. Unsupported endpoints are marked honestly; no coverage percentage is claimed.

## Source & version

- **API:** Dataiku DSS 15 REST API (public API; calls are relative to `/public/api` on the DSS server).
- **Official docs:** https://doc.dataiku.com/dss/api/15/rest/
- **Snapshot:** official REST page fetched **2026-12-11** (HTTP `Last-Modified: Wed, 30 Sep 2026 15:39:28 GMT`); DSS major version **15**. The page carries no patch version; `/dss/api/latest/rest/` serves the same page.
- **Tie-breaker for rendering omissions:** the official Python client (`dataiku/dataiku-api-client-python`, master, `dataikuapi/dss/*.py`) decides path segments or verbs the page rendering omits; each such row carries a `deviation` entry in the JSON and a note below.
- **Version evidence:** 15.0.1 (live runs against a disposable trial account, 2026-09-14 to 2026-10-12); route deviations below record what the 15.0.1 trial or the official Python client confirmed. DSS 14 documented /admin/users/actions/external-users and /admin/users/actions/external-groups; the SDK falls back to them on a 404 only.
- **Machine-readable companion:** [docs/API-COVERAGE-DSS-15.json](./API-COVERAGE-DSS-15.json) (same rows plus `meta`, `sdkOnly` and `sourceOnlyEndpoints`).
- **CLI catalogue (actual programmatic registry):** `buildCommandRegistry()` = **64 resources / 603 actions**, of which **56 resources / 595 actions** are API-facing and 8 are meta-commands (`agent`, `auth`, `batch`, `cleanup`, `commands`, `fixtures`, `install-skill`, `version`). These totals are checked against the registry by `tests/api-coverage-matrix.test.ts`; the endpoint rows below are the 2026-12-11 snapshot.

## Counting rules (read before citing numbers)

- One row = one documented operation entry (method + URI, identity by doc anchor): **407 entries across 42 sections**. The page documents `GET /admin/connections/{connectionName}` twice, so the 407 entries resolve to **406 distinct (method, URI) pairs**; both connection entries are retained.
- Query-parameter variants documented on one row are not double-counted (the docs fold them into `{?param}` suffixes).
- Where the SDK reaches the same capability on a different path or verb, the row is marked **implemented** with a deviation note (never counted twice).
- **No parity percentage is claimed.** Published tallies are raw row counts validated against the programmatic CLI registry at snapshot time.
- Working-tree snapshot 2026-12-11: **407 implemented**, **0 not implemented** of 407 official rows. A row is marked implemented only when its mapped SDK method exists on the exported resource class and its route was confirmed (see Mapping validation).

## Mapping validation (machine-checked)

- Every nonempty CLI mapping in this matrix exists in the current catalogue (`buildCommandRegistry()`); the mapped action is one whose handler (or a helper it calls) invokes the mapped SDK method.
- Every cited SDK method is a public method (own or inherited) on an exported client resource class.
- `verification: "request-trace"` rows had at least one mapped SDK method driven against a fake local transport that sent the documented verb and path (or the recorded deviation); `verification: "source-review"` rows were confirmed by reading the resource code where the route needs a valid body, a helper, or an indirection.
- 8 meta-commands (`agent.contract`, `auth.login`, `batch.*`, `cleanup.*`, `commands.run`, `fixtures.*`, `install-skill.*`, `version.run`) drive no REST endpoint and never appear as coverage.
- This document describes source-level wiring only; the trial notes record which routes were confirmed on DSS 15.0.1.

## Legend

- Status `yes` - an SDK method exercises this endpoint. SDK column: `Class.method`; CLI column: registered actions that route through it (including pre-check calls inside handlers).
- Status `no` - no SDK method at snapshot. Honest gap; this document records it, it does not mandate implementing it.
- Notes flag documented-vs-implementation drift (verb, path shape, body/query parameters) or scope decisions.

## Per-section totals

| Section | Implemented | Total |
|---|---|---|
| Project Folders | 8 | 8 |
| Projects | 14 | 14 |
| Workspaces | 8 | 8 |
| Collections | 8 | 8 |
| Data Quality | 14 | 14 |
| Flow | 4 | 4 |
| Datasets | 26 | 26 |
| LLM Mesh | 3 | 3 |
| Knowledge Banks | 2 | 2 |
| Dataset Statistics | 7 | 7 |
| Jobs | 5 | 5 |
| Scenarios | 16 | 16 |
| Machine Learning - Lab | 32 | 32 |
| Machine Learning - Saved models | 28 | 28 |
| Machine Learning - Experiment tracking | 6 | 6 |
| Managed Folders | 9 | 9 |
| Recipes | 7 | 7 |
| Streaming endpoints | 8 | 8 |
| Continuous activities | 4 | 4 |
| Webapps | 7 | 7 |
| Notebooks | 8 | 8 |
| Macros | 6 | 6 |
| Long tasks | 3 | 3 |
| Meanings | 4 | 4 |
| Plugins | 33 | 33 |
| Libraries | 7 | 7 |
| API Services | 6 | 6 |
| Bundles, Design-side | 6 | 6 |
| Bundles, Automation-side | 7 | 7 |
| Project Deployer | 24 | 24 |
| Wiki | 5 | 5 |
| Discussions | 5 | 5 |
| Dashboards | 6 | 6 |
| Insights | 5 | 5 |
| SQL queries | 3 | 3 |
| Connections | 7 | 7 |
| Security | 25 | 25 |
| DSS administration | 18 | 18 |
| Internal Metrics | 2 | 2 |
| Model Comparisons | 5 | 5 |
| Evaluation Comparisons | 5 | 5 |
| Feature Store | 1 | 1 |
| **Total** | **407** | **407** |

## Endpoint matrix

### Project Folders (8/8)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/project-folders/` | yes | ProjectFoldersResource.root | `dss project-folder root` |  |
| `GET` | `/project-folders/{folderId}` | yes | ProjectFoldersResource.get | `dss project-folder delete`, `dss project-folder get` |  |
| `GET` | `/project-folders/{folderId}/settings` | yes | ProjectFoldersResource.getSettings | `dss project-folder settings-get` |  |
| `PUT` | `/project-folders/{folderId}/settings` | yes | ProjectFoldersResource.updateSettings | `dss project-folder settings-set` |  |
| `POST` | `/project-folders/{folderId}/move{?destination}` | yes | ProjectFoldersResource.move | `dss project-folder move` |  |
| `DELETE` | `/project-folders/{folderId}` | yes | ProjectFoldersResource.delete | `dss project-folder delete` |  |
| `POST` | `/project-folders/{folderId}/children{?name}` | yes | ProjectFoldersResource.createChild | `dss project-folder create-child` |  |
| `POST` | `/project-folders/{folderId}/projects/{projectKey}/move{?destination}` | yes | ProjectFoldersResource.moveProject | `dss project-folder move-project` |  |

### Projects (14/14)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{?tags}` | yes | ProjectsResource.list | `dss project list` | Docs publish the list endpoint as GET /projects/{tags} with an optional tags selector; the SDK GETs /projects/ and filters client-side. The same normalized shape also matches GET /projects/{projectKey}/ (project details), so both list and get land on this row. |
| `POST` | `/projects/{?projectFolderId}` | yes | ProjectsResource.createProject | `dss project create` |  |
| `GET` | `/projects/{projectKey}/metadata` | yes | ProjectsResource.metadata | `dss project metadata` |  |
| `PUT` | `/projects/{projectKey}/metadata` | yes | ProjectsResource.setMetadata | `dss project metadata-set` | Already wrapped at snapshot time; the earlier not-implemented mark was stale. |
| `GET` | `/projects/{projectKey}/permissions` | yes | ProjectsResource.getPermissions | `dss app permissions-diff`, `dss app permissions-restore`, `dss app permissions-snapshot`, `dss project permissions-get` |  |
| `PUT` | `/projects/{projectKey}/permissions` | yes | ProjectsResource.setPermissions | `dss app permissions-restore`, `dss project permissions-set` |  |
| `GET` | `/projects/{projectKey}/variables` | yes | VariablesResource.get, VariablesResource.set | `dss variable get`, `dss variable set` |  |
| `PUT` | `/projects/{projectKey}/variables` | yes | VariablesResource.set | `dss variable set` |  |
| `DELETE` | `/projects/{projectKey}{?dropData}` | yes | ApplicationsResource.deleteInstance, ProjectsResource.deleteProject | `dss app delete-instance`, `dss project delete` |  |
| `GET` | `/projects/{projectKey}/export{?exportUploads}{?exportManaged}{?exportAnalysisModels}{?exportSavedModels}` | yes | ProjectsResource.exportArchive | `dss project export` | Verb drift: official GET /export{?exportUploads}{?exportManaged}{?exportAnalysisModels}{?exportSavedModels}; SDK POSTs /export and streams the archive. Path/verb deviation: SDK sends `POST /projects/{projectKey}/export (default); GET /projects/{projectKey}/export{?exportUploads}{?exportManaged}{?exportAnalysisModels}{?exportSavedModels} with { method: "GET" }`. ProjectsResource.exportArchive POSTs the options as a JSON body by default, as the official Python client (DSSProject.get_export_stream) does and as live DSS accepted; the documented GET form is available through the method option (dss project export --method GET). |
| `POST` | `/projects/{projectKey}/duplicate` | yes | ProjectsResource.duplicate | `dss project duplicate` |  |
| `POST` | `/projects/{projectKey}/actions/push-to-git-remote{?remote}` | yes | ProjectsResource.pushToGitRemote | `dss project push-to-git-remote` | One-shot push of the public API; the project-git resource covers the per-project Git family (branches, commits, pull, remotes). |
| `GET` | `/projects/{projectKey}/tags` | yes | ProjectsResource.tags | `dss project tags-get` |  |
| `PUT` | `/projects/{projectKey}/tags` | yes | ProjectsResource.setTags | `dss project tags-set` |  |

### Workspaces (8/8)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/workspaces/` | yes | WorkspacesResource.list | `dss workspace list` |  |
| `POST` | `/workspaces/` | yes | WorkspacesResource.create | `dss workspace create` |  |
| `GET` | `/workspaces/{workspaceKey}` | yes | WorkspacesResource.get | `dss workspace get` |  |
| `PUT` | `/workspaces/{workspaceKey}` | yes | WorkspacesResource.updateSettings | `dss workspace update-settings` |  |
| `DELETE` | `/workspaces/{workspaceKey}` | yes | WorkspacesResource.delete | `dss workspace delete` |  |
| `GET` | `/workspaces/{workspaceKey}/objects` | yes | WorkspacesResource.listObjects | `dss workspace list-objects` |  |
| `POST` | `/workspaces/{workspaceKey}/objects` | yes | WorkspacesResource.addObject | `dss workspace add-object` |  |
| `DELETE` | `/workspaces/{workspaceKey}/objects/{workspaceObjectId}` | yes | WorkspacesResource.removeObject | `dss workspace remove-object` |  |

### Collections (8/8)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/data-collections/` | yes | DataCollectionsResource.list | `dss data-collection list` |  |
| `POST` | `/data-collections/` | yes | DataCollectionsResource.create | `dss data-collection create` |  |
| `GET` | `/data-collections/{dataCollectionId}` | yes | DataCollectionsResource.get | `dss data-collection get` |  |
| `PUT` | `/data-collections/{dataCollectionId}` | yes | DataCollectionsResource.update | `dss data-collection settings-set` |  |
| `DELETE` | `/data-collections/{dataCollectionId}` | yes | DataCollectionsResource.delete | `dss data-collection delete` |  |
| `GET` | `/data-collections/{dataCollectionId}/objects` | yes | DataCollectionsResource.listObjects | `dss data-collection list-objects` |  |
| `POST` | `/data-collections/{dataCollectionId}/objects` | yes | DataCollectionsResource.addObject | `dss data-collection add-object` |  |
| `DELETE` | `/data-collections/{dataCollectionId}/objects/dataset/{projectKey}/{datasetName}` | yes | DataCollectionsResource.removeDataset | `dss data-collection remove-dataset` |  |

### Data Quality (14/14)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/data-quality/status` | yes | DataQualityResource.instanceStatus | `dss data-quality instance-status` |  |
| `GET` | `/projects/{projectKey}/data-quality/status{?onlyMonitored}` | yes | DataQualityResource.projectStatus | `dss data-quality project-status` |  |
| `GET` | `/projects/{projectKey}/data-quality/timeline{?minTimestamp}{?maxTimestamp}` | yes | DataQualityResource.projectTimeline | `dss data-quality project-timeline` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/rules` | yes | DataQualityResource.getRule, DataQualityResource.listRules, DataQualityResource.rules, DataQualityResource.updateRule | `dss data-quality create-rule`, `dss data-quality delete-rule`, `dss data-quality get-rule`, `dss data-quality rules`, `dss data-quality update-rule` |  |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/rules` | yes | DataQualityResource.createRule | `dss data-quality create-rule` |  |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/get-partitions-status` | yes | DataQualityResource.partitionsStatus | `dss data-quality partitions-status` | `partitions` is a repeated query parameter (dataikuapi). DSS 15 throws a NullPointerException without it, so the SDK sends `NP` when no partition is given. |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/actions/compute-rules` | yes | DataQualityResource.computeRules, DataQualityResource.computeRulesAndWait | `dss data-quality compute` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/status` | yes | DataQualityResource.currentStatus | `dss data-quality current-status` | DataQualityResource.currentStatus reads this route; `DataQualityResource.status` reads /status-by-partition (previously mis-mapped to this row). |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/status-by-partition{?includeAllPartitions}` | yes | DataQualityResource.status, DataQualityResource.statusByPartition | `dss data-quality status`, `dss data-quality status-by-partition` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/last-rules-result{?partition}{?ruleId}` | yes | DataQualityResource.lastResults | `dss data-quality assert-results`, `dss data-quality last-results` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/rules-history{?minTimestamp}{?maxTimestamp}{?resultsPerPage}{?page}{?ruleIds}` | yes | DataQualityResource.history | `dss data-quality history` |  |
| `PUT` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/rules/{ruleId}` | yes | DataQualityResource.updateRule | `dss data-quality update-rule` |  |
| `DELETE` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/rules/{ruleId}` | yes | DataQualityResource.deleteRule | `dss data-quality delete-rule` |  |
| `DELETE` | `/projects/{projectKey}/datasets/{datasetName}/data-quality/history/{partition}` | yes | DataQualityResource.deleteHistory | `dss data-quality delete-history` | URI corrected from the earlier `/{partition}/rules-history` transcription to the documented `/history/{partition}` (dataikuapi `clear_rules_history` uses the same path). |

### Flow (4/4)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `POST` | `/projects/{projectKey}/flow/documentation/generate` | yes | FlowResource.generateDocumentation | `dss flow generate-documentation` |  |
| `POST` | `/projects/{projectKey}/flow/documentation/generate-with-template` | yes | FlowResource.generateDocumentation | `dss flow generate-documentation` |  |
| `POST` | `/projects/{projectKey}/flow/documentation/generate-with-template-in-folder{?folderId}{?path}` | yes | FlowResource.generateDocumentation | `dss flow generate-documentation` |  |
| `GET` | `/projects/{projectKey}/flow/documentation/generated/{exportId}` | yes | FlowResource.downloadDocumentation | `dss flow download-documentation`, `dss flow generate-documentation` |  |

### Datasets (26/26)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/datasets/{?tags}{?foreign}` | yes | DatasetsResource.list, ProjectsResource.map | `dss dataset create`, `dss dataset import-file`, `dss dataset list`, `dss project map` |  |
| `POST` | `/projects/{projectKey}/datasets/` | yes | DatasetsResource.create, DatasetsResource.clone | `dss dataset clone`, `dss dataset create` |  |
| `POST` | `/projects/{projectKey}/datasets/managed` | yes | DatasetsResource.createManaged | `dss dataset create-managed` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}` | yes | DatasetsResource.get | `dss dataset clone`, `dss dataset delete`, `dss dataset get`, `dss dataset source`, `dss dataset update` |  |
| `PUT` | `/projects/{projectKey}/datasets/{datasetName}` | yes | DatasetsResource.update | `dss dataset update` |  |
| `DELETE` | `/projects/{projectKey}/datasets/{datasetName}{?dropData}` | yes | DatasetsResource.delete, RecipesResource.create | `dss dataset delete`, `dss recipe create` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/metadata` | yes | DatasetsResource.metadata | `dss dataset metadata` |  |
| `PUT` | `/projects/{projectKey}/datasets/{datasetName}/metadata` | yes | DatasetsResource.updateMetadata | `dss dataset metadata-set` | Already wrapped at snapshot time; the earlier not-implemented mark was stale. |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/info` | yes | DatasetsResource.info | `dss dataset info` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/schema` | yes | DatasetsResource.getSchemaObject, DatasetsResource.schema | `dss dataset assert-schema`, `dss dataset refresh-schema`, `dss dataset schema` |  |
| `PUT` | `/projects/{projectKey}/datasets/{datasetName}/schema` | yes | DatasetsResource.updateSchema | `dss dataset refresh-schema` |  |
| `GET` | `/projects/datasets/column-lineage{?columnName}{?maxDatasetCount}` | yes | DatasetsResource.getColumnLineage | `dss dataset column-lineage` | Path drift: docs render a merged project-scoped route GET /projects/{pk}/datasets/column-lineage{?columnName}{?maxDatasetCount}; the SDK (matching the official Python client) calls dataset-scoped GET /projects/{pk}/datasets/{datasetName}/column-lineage?columnName=...&maxDatasetCount=... Path/verb deviation: SDK sends `GET /projects/{projectKey}/datasets/{datasetName}/column-lineage{?columnName}{?maxDatasetCount}`. The REST page renders a route without the project and dataset segments; the SDK calls the dataset-scoped route used by the official Python client (DSSDataset.get_column_lineage). |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/data{?format}{?formatParams}{?columns}{?partitions}{?filter}{?sampling}` | yes | DatasetsResource.assertRowCount, DatasetsResource.download, DatasetsResource.preview | `dss dataset assert-count`, `dss dataset download`, `dss dataset preview` |  |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/data` | yes | DatasetsResource.preview, DatasetsResource.download | `dss dataset download`, `dss dataset preview` | A read, not a write: the POST variant of Get data. Used when --columns/--partitions select data; DSS 15 also needs `format` in the body and honors `sampling` (HEAD_SEQUENTIAL maxRecords) for the row cap. There is still no public endpoint that writes dataset rows. |
| `DELETE` | `/projects/{projectKey}/datasets/{datasetName}/data/{?partitions}` | yes | DatasetsResource.clear | `dss dataset clear` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/partitions` | yes | DatasetsResource.listPartitions | `dss dataset list-partitions` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/metrics/last/{partition}` | yes | MetricsResource.getDatasetMetrics | `dss metrics dataset-get` | The partition path segment is sent (percent-encoded); omitted or empty means the non-partitioned `NP` values. |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/metrics/history/{partition}{?metricLookup}` | yes | MetricsResource.getDatasetMetricHistory | `dss metrics dataset-history` | The partition path segment is sent (percent-encoded); omitted or empty means `NP`. |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/actions/synchronizeHiveMetastore` | yes | DatasetsResource.synchronizeHiveMetastore | `dss dataset sync-hive-metastore` |  |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/actions/updateFromHive` | yes | DatasetsResource.updateFromHive | `dss dataset update-from-hive` |  |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/actions/computeMetrics/{?partitions}` | yes | MetricsResource.computeDatasetMetrics | `dss metrics dataset-compute` |  |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/actions/runChecks/{?partitions}` | yes | MetricsResource.runDatasetChecks | `dss metrics dataset-run-checks` |  |
| `GET` | `/projects/{projectKey}/datasets/tables-import/actions/list-schemas{?connectionName}` | yes | ConnectionsResource.schemas | `dss connection schemas` |  |
| `GET` | `/projects/{projectKey}/datasets/tables-import/actions/list-tables{?connectionName}{?catalogName}{?schemaName}` | yes | ConnectionsResource.tables | `dss connection tables` |  |
| `POST` | `/projects/{projectKey}/datasets/tables-import/actions/prepare-from-keys` | yes | ConnectionsResource.prepareTablesImport | `dss connection prepare-import` |  |
| `POST` | `/projects/{projectKey}/datasets/tables-import/actions/execute-from-candidates` | yes | ConnectionsResource.executeTablesImport | `dss connection execute-import` |  |

### LLM Mesh (3/3)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/llms/{?purpose}` | yes | LlmsResource.list | `dss llm list` | Optional ?purpose query forwarded; SDK path keeps the trailing slash (/llms/). |
| `POST` | `/projects/{projectKey}/llms/completions` | yes | LlmsResource.completions | `dss llm completions` |  |
| `POST` | `/projects/{projectKey}/llms/embeddings` | yes | LlmsResource.embeddings | `dss llm embeddings` |  |

### Knowledge Banks (2/2)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `POST` | `/projects/{projectKey}/knowledge-banks/{knowledgeBankId}/search` | yes | KnowledgeBanksResource.search | `dss knowledge-bank search` |  |
| `POST` | `/projects/{projectKey}/knowledge-banks/{knowledgeBankId}/clear` | yes | KnowledgeBanksResource.clear | `dss knowledge-bank clear` |  |

### Dataset Statistics (7/7)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/statistics/worksheets/` | yes | StatisticsResource.listWorksheets | `dss statistics list-worksheets` |  |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/statistics/worksheets/` | yes | StatisticsResource.createWorksheet | `dss statistics create-worksheet` |  |
| `GET` | `/projects/{projectKey}/datasets/{datasetName}/statistics/worksheets/{worksheetId}` | yes | StatisticsResource.getWorksheet, StatisticsResource.runWorksheet | `dss statistics get-worksheet`, `dss statistics run-worksheet` |  |
| `PUT` | `/projects/{projectKey}/datasets/{datasetName}/statistics/worksheets/{worksheetId}` | yes | StatisticsResource.updateWorksheet | `dss statistics update-worksheet` |  |
| `DELETE` | `/projects/{projectKey}/datasets/statistics/worksheets/{worksheetId}` | yes | StatisticsResource.deleteWorksheet | `dss statistics delete-worksheet` | Docs quirk: official DELETE URI omits {datasetName}; SDK scopes worksheets under the dataset path. Path/verb deviation: SDK sends `DELETE /projects/{projectKey}/datasets/{datasetName}/statistics/worksheets/{worksheetId}`. The REST page omits the dataset segment from this URI; the official Python client (DSSStatisticsWorksheet.delete) sends it. |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/statistics/worksheets/{worksheetId}/actions/run-card` | yes | StatisticsResource.runCard | `dss statistics run-card` |  |
| `POST` | `/projects/{projectKey}/datasets/{datasetName}/statistics/worksheets/{worksheetId}/actions/run-computation` | yes | StatisticsResource.runComputation | `dss statistics run-computation` |  |

### Jobs (5/5)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/jobs/{?limit}` | yes | JobsResource.list | `dss job list` |  |
| `POST` | `/projects/{projectKey}/jobs` | yes | JobsResource.build, JobsResource.buildAndWait, JobsResource.buildOutputs | `dss job build`, `dss job build-and-wait` |  |
| `GET` | `/projects/{projectKey}/jobs/{jobId}` | yes | JobsResource.get, JobsResource.wait | `dss job get`, `dss job monitor`, `dss job wait`, `dss job watch` |  |
| `POST` | `/projects/{projectKey}/jobs/{jobId}/abort` | yes | JobsResource.abort | `dss job abort` |  |
| `GET` | `/projects/{projectKey}/jobs/{jobId}/log{?activity}` | yes | JobsResource.log | `dss job log` |  |

### Scenarios (16/16)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/scenarios/` | yes | ScenariosResource.list | `dss scenario create`, `dss scenario list` |  |
| `POST` | `/projects/{projectKey}/scenarios/` | yes | ScenariosResource.create, ScenariosResource.runScript | `dss code run`, `dss scenario create` |  |
| `GET` | `/projects/{projectKey}/scenarios/{scenarioId}/` | yes | ScenariosResource.get, ScenariosResource.update | `dss scenario delete`, `dss scenario get`, `dss scenario run-as-set`, `dss scenario update` |  |
| `GET` | `/projects/{projectKey}/scenarios/{scenarioId}/light` | yes | ScenariosResource.status, ScenariosResource.setActive | `dss scenario active-set`, `dss scenario status` |  |
| `GET` | `/projects/{projectKey}/scenarios/{scenarioId}/payload` | yes | ScenariosResource.getPayload | `dss scenario payload-get` |  |
| `DELETE` | `/projects/{projectKey}/scenarios/{scenarioId}/` | yes | ScenariosResource.delete | `dss scenario delete` |  |
| `POST` | `/projects/{projectKey}/scenarios/{scenarioId}/run` | yes | ScenariosResource.run, ScenariosResource.runAndWait | `dss scenario run`, `dss scenario run-and-wait` |  |
| `POST` | `/projects/{projectKey}/scenarios/{scenarioId}/abort` | yes | ScenariosResource.abort | `dss scenario abort` |  |
| `GET` | `/projects/{projectKey}/scenarios/{scenarioId}/get-last-runs/{?limit}` | yes | ScenariosResource.getLastRuns | `dss scenario get-run`, `dss scenario last-runs` |  |
| `GET` | `/projects/{projectKey}/scenarios/{scenarioId}/get-run-for-trigger/{?triggerId}{?triggerRunId}` | yes | ScenariosResource.getRunForTrigger, ScenariosResource.runAndWait, ScenariosResource.runScript | `dss code run`, `dss scenario get-run-for-trigger`, `dss scenario run`, `dss scenario run-and-wait` | `scenario get-run-for-trigger` resolves a trigger run id to its scenario run (PENDING/RUNNING/FINISHED/CANCELLED). Run tracking also reads GET /scenarios/trigger/{scenarioId}/{triggerId} through a private helper to detect a cancelled fire; public entry points are runAndWait/runScript. |
| `GET` | `/projects/{projectKey}/scenarios/{scenarioId}/{runId}` | yes | ScenariosResource.getRunDetails | `dss scenario get-run` |  |
| `GET` | `/projects/{projectKey}/scenarios/{scenarioId}/{runId}/log{?stepId}` | yes | ScenariosResource.getRunLog | `dss scenario log` |  |
| `GET` | `/projects/{projectKey}/scenarios/trigger/{scenarioId}/{triggerId}{?triggerRunId}` | yes | ScenariosResource.runAndWait, ScenariosResource.runScript | `dss code run`, `dss scenario run`, `dss scenario run-and-wait` | Same private tracking helper as get-run-for-trigger; public entry points are runAndWait/runScript. |
| `PUT` | `/projects/{projectKey}/scenarios/{scenarioId}` | yes | ScenariosResource.update | `dss scenario update` |  |
| `PUT` | `/projects/{projectKey}/scenarios/{scenarioId}/light` | yes | ScenariosResource.setActive | `dss scenario active-set` | SDK setActive verifies via GET before/after PUT of the light form. |
| `PUT` | `/projects/{projectKey}/scenarios/{scenarioId}/payload` | yes | ScenariosResource.setPayload | `dss scenario payload-set` |  |

### Machine Learning - Lab (32/32)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/lab` | yes | AnalysesResource.list | `dss analysis list` |  |
| `POST` | `/projects/{projectKey}/lab` | yes | AnalysesResource.create | `dss analysis create` |  |
| `GET` | `/projects/{projectKey}/lab/{analysisId}/` | yes | AnalysesResource.get | `dss analysis delete`, `dss analysis get` |  |
| `PUT` | `/projects/{projectKey}/lab/{analysisId}/` | yes | AnalysesResource.update | `dss analysis update` |  |
| `DELETE` | `/projects/{projectKey}/lab/{analysisId}/` | yes | AnalysesResource.delete | `dss analysis delete` |  |
| `GET` | `/projects/{projectKey}/lab/{analysisId}/models/` | yes | AnalysesResource.listMlTasks | `dss analysis list-ml-tasks` |  |
| `POST` | `/projects/{projectKey}/lab/{analysisId}/models/` | yes | MlTasksResource.create | `dss ml-task create` |  |
| `GET` | `/projects/{projectKey}/models/lab` | yes | MlTasksResource.list | `dss ml-task list` |  |
| `POST` | `/projects/{projectKey}/models/lab` | yes | MlTasksResource.createForDataset | `dss ml-task create-for-dataset` | Creates the visual analysis and the task; supports time series forecasting (timeVariable, timeseriesIdentifiers). |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/settings` | yes | MlTasksResource.getSettings | `dss ml-task get-settings` |  |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/status` | yes | MlTasksResource.listTrainedModels, MlTasksResource.status | `dss ml-task list-models`, `dss ml-task status` |  |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/guess{?predictionType}{?targetVariable}{?timeVariable}{?timeseriesIdentifiers}{?fullReguess}` | yes | MlTasksResource.reguess | `dss ml-task reguess` | Documented POST (dataikuapi sends PUT; DSS 15 accepts both). |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/reguess-with-forecasting-params` | yes | MlTasksResource.reguessForecasting | `dss ml-task reguess-forecasting` |  |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/train` | yes | MlTasksResource.train | `dss ml-task train` |  |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models-snippets` | yes | MlTasksResource.modelsSnippets | `dss ml-task models-snippets` | DSS 15 reads the optional `{modelsIds}` filter from a JSON body on this GET, which `fetch` cannot send; MlTasksResource.modelsSnippets goes through DataikuClient.getWithBody (node:http, one attempt, no redirect following). |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/details` | yes | MlTasksResource.trainedModelDetails | `dss ml-task model-details` |  |
| `PUT` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/user-meta` | yes | MlTasksResource.model, TrainedModel.setUserMeta | `dss ml-task set-user-meta` |  |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/actions/deployToFlow` | yes | MlTasksResource.deployToFlow | `dss ml-task deploy` |  |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/scoring-jar{?fullClassName}{?includeLibs}` | yes | MlTasksResource.model, TrainedModel.downloadScoringJar | `dss ml-task download-scoring-jar` | License-gated: DSS answers 403 "Model export is not licensed" without the export license. |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/scoring-pmml` | yes | MlTasksResource.model, TrainedModel.downloadScoringPmml | `dss ml-task download-scoring-pmml` | License-gated: DSS answers 403 "Model export is not licensed" without the export license. |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/subpopulation-analyses` | yes | MlTasksResource.model, TrainedModel.compute | `dss ml-task compute-diagnostics` | `--kind subpopulation-analyses`; DSS rejects multiclass models. |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/subpopulation-analyses` | yes | MlTasksResource.model, TrainedModel.get | `dss ml-task diagnostics` | `--kind subpopulation-analyses`. |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/partial-dependencies` | yes | MlTasksResource.model, TrainedModel.compute | `dss ml-task compute-diagnostics` | `--kind partial-dependencies`. |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/partial-dependencies` | yes | MlTasksResource.model, TrainedModel.get | `dss ml-task diagnostics` | `--kind partial-dependencies`. |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/timeseries-residuals` | yes | MlTasksResource.model, TrainedModel.compute | `dss ml-task compute-diagnostics` | `--kind timeseries-residuals` (forecasting models). |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/timeseries-residuals` | yes | MlTasksResource.model, TrainedModel.get | `dss ml-task diagnostics` | `--kind timeseries-residuals` (forecasting models). |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/per-timeseries-metrics` | yes | MlTasksResource.model, TrainedModel.get | `dss ml-task diagnostics` | `--kind per-timeseries-metrics` (forecasting models). |
| `GET` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/per-timeseries-evaluation-forecasts` | yes | MlTasksResource.model, TrainedModel.get | `dss ml-task diagnostics` | `--kind per-timeseries-evaluation-forecasts` (forecasting models). |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/generate-documentation-from-default-template` | yes | MlTasksResource.model, TrainedModel.generateDocumentation | `dss ml-task generate-documentation` |  |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/generate-documentation-from-custom-template` | yes | MlTasksResource.model, TrainedModel.generateDocumentation | `dss ml-task generate-documentation` | `--template-file PATH` (multipart `file`). |
| `POST` | `/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models/{modelFullId}/generate-documentation-from-template-in-folder{?folderId}{?path}` | yes | MlTasksResource.model, TrainedModel.generateDocumentation | `dss ml-task generate-documentation` | `--folder FOLDER_ID --path PATH`. |
| `GET` | `/projects/{projectKey}/models/lab/documentations/{exportId}` | yes | MlTasksResource.downloadModelDocumentation | `dss ml-task download-documentation`, `dss ml-task reguess-forecasting` | `generate-documentation --output PATH` waits and downloads in one call. |

### Machine Learning - Saved models (28/28)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/savedmodels/` | yes | SavedModelsResource.list | `dss saved-model list` |  |
| `POST` | `/projects/{projectKey}/savedmodels/` | yes | SavedModelsResource.createExternal | `dss saved-model create-external` | The SDK POSTs the collection root; the former `/savedmodels/create-external` path answers 405 on DSS 15.0.1. |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}` | yes | SavedModelsResource.get | `dss saved-model delete`, `dss saved-model get` |  |
| `PUT` | `/projects/{projectKey}/savedmodels/{savedModelId}` | yes | SavedModelsResource.updateSettings | `dss saved-model update-settings` | Already implemented; the row was stale. |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions` | yes | SavedModelsResource.listVersions | `dss saved-model list-versions` |  |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}{?codeEnvName}{?containerExecConfigName}{?folderRef}{?path}` | yes | SavedModelsResource.importMlflowVersion, SavedModelsResource.importMlflowVersionFromFolder | `dss saved-model import-mlflow-version`, `dss saved-model import-mlflow-version-from-folder` |  |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/snippet` | yes | SavedModelsResource.versionSnippet | `dss saved-model version-snippet` |  |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/details` | yes | SavedModelsResource.versionDetails | `dss saved-model version-details` |  |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/actions/setActive` | yes | SavedModelsResource.setActiveVersion | `dss saved-model set-active` |  |
| `PUT` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/user-meta` | yes | SavedModelsResource.setUserMeta | `dss saved-model set-user-meta` |  |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/actions/delete-versions` | yes | SavedModelsResource.deleteVersions | `dss saved-model delete-versions` | Destructive; sent exactly once (retryMaxAttempts 1) with JSON body {versions, removeIntermediate}, as the official Python client (DSSSavedModel.delete_versions) does. Earlier matrix text that described a mutating GET /delete-versions came from a stale page render. |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/external-ml/metadata` | yes | SavedModelsResource.externalMetadataGet | `dss saved-model external-metadata-get` |  |
| `PUT` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/external-ml/metadata` | yes | SavedModelsResource.externalMetadataPut | `dss saved-model external-metadata-put` |  |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/external-ml/actions/evaluate` | yes | SavedModelsResource.evaluateVersion | `dss saved-model evaluate-version` |  |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/scoring-jar{?fullClassName}{?includeLibs}` | yes | SavedModelsResource.downloadScoringJar | `dss saved-model download-scoring-jar` |  |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/scoring-pmml` | yes | SavedModelsResource.downloadScoringPmml | `dss saved-model download-scoring-pmml` |  |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/subpopulation-analyses` | yes | SavedModelsResource.version, TrainedModel.compute | `dss saved-model compute-diagnostics` | `--kind subpopulation-analyses`; DSS rejects multiclass models. |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/subpopulation-analyses` | yes | SavedModelsResource.version, TrainedModel.get | `dss saved-model diagnostics` | `--kind subpopulation-analyses`. |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/partial-dependencies` | yes | SavedModelsResource.version, TrainedModel.compute | `dss saved-model compute-diagnostics` | `--kind partial-dependencies`. |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/partial-dependencies` | yes | SavedModelsResource.version, TrainedModel.get | `dss saved-model diagnostics` | `--kind partial-dependencies`. |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/timeseries-residuals` | yes | SavedModelsResource.version, TrainedModel.compute | `dss saved-model compute-diagnostics` | `--kind timeseries-residuals` (forecasting models). |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/timeseries-residuals` | yes | SavedModelsResource.version, TrainedModel.get | `dss saved-model diagnostics` | `--kind timeseries-residuals` (forecasting models). |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/per-timeseries-metrics` | yes | SavedModelsResource.version, TrainedModel.get | `dss saved-model diagnostics` | `--kind per-timeseries-metrics` (forecasting models). |
| `GET` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/per-timeseries-evaluation-forecasts` | yes | SavedModelsResource.version, TrainedModel.get | `dss saved-model diagnostics` | `--kind per-timeseries-evaluation-forecasts` (forecasting models). |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/generate-documentation-from-default-template` | yes | SavedModelsResource.version, TrainedModel.generateDocumentation | `dss saved-model generate-documentation` |  |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/generate-documentation-from-custom-template` | yes | SavedModelsResource.version, TrainedModel.generateDocumentation | `dss saved-model generate-documentation` | `--template-file PATH` (multipart `file`). |
| `POST` | `/projects/{projectKey}/savedmodels/{savedModelId}/versions/{versionId}/generate-documentation-from-template-in-folder{?folderId}{?path}` | yes | SavedModelsResource.version, TrainedModel.generateDocumentation | `dss saved-model generate-documentation` | `--folder FOLDER_ID --path PATH`. |
| `GET` | `/projects/{projectKey}/savedmodels/documentations/{exportId}` | yes | SavedModelsResource.downloadDocumentation | `dss saved-model download-documentation`, `dss saved-model evaluate-version` | `generate-documentation --output PATH` waits and downloads in one call. |

### Machine Learning - Experiment tracking (6/6)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/api/2.0/mlflow/extension/models/{runId}` | yes | MlflowExtensionResource.listModels | `dss mlflow list-models` | Sends `x-dku-mlflow-project-key`. |
| `POST` | `/api/2.0/mlflow/extension/set-run-inference-info` | yes | MlflowExtensionResource.setRunInferenceInfo | `dss mlflow set-inference-info` | Validates prediction type and classes like dataikuapi; DSS stores them as run tags `dku-ext.predictionType`, `dku-ext.targetClasses`. |
| `POST` | `/api/2.0/mlflow/extension/deploy-run` | yes | MlflowExtensionResource.deployRun | `dss mlflow deploy-run` | Query parameters as dataikuapi `deploy_run_model` sends them; synchronous, so long model loads need `--request-timeout`. |
| `POST` | `/api/2.0/mlflow/extension/create-project-experiments-dataset` | yes | MlflowExtensionResource.createExperimentsDataset | `dss mlflow create-experiments-dataset` | Creates an `ExperimentsDB` dataset. |
| `POST` | `/api/2.0/mlflow/extension/garbage-collect` | yes | MlflowExtensionResource.garbageCollect | `dss mlflow garbage-collect` |  |
| `DELETE` | `/api/2.0/mlflow/extension/clean-db/{projectKey}` | yes | MlflowExtensionResource.cleanDb | `dss mlflow clean-db` | Admin; classified destructive, supports `--plan`/`--dry-run`. |

### Managed Folders (9/9)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/managedfolders/` | yes | FoldersResource.list, FoldersResource.resolveId, ProjectsResource.map | `dss folder create`, `dss folder list`, `dss project map` |  |
| `POST` | `/projects/{projectKey}/managedfolders` | yes | FoldersResource.create | `dss folder create` |  |
| `GET` | `/projects/{projectKey}/managedfolders/{folderId}` | yes | FoldersResource.get, FoldersResource.update | `dss folder delete`, `dss folder get`, `dss folder update` |  |
| `PUT` | `/projects/{projectKey}/managedfolders/{folderId}` | yes | FoldersResource.update | `dss folder update` |  |
| `DELETE` | `/projects/{projectKey}/managedfolders/{folderId}` | yes | FoldersResource.delete | `dss folder delete` |  |
| `GET` | `/projects/{projectKey}/managedfolders/{folderId}/contents/` | yes | FoldersResource.contents | `dss folder contents` |  |
| `GET` | `/projects/{projectKey}/managedfolders/{folderId}/contents/{path}` | yes | FoldersResource.download | `dss folder download` |  |
| `DELETE` | `/projects/{projectKey}/managedfolders/{folderId}/contents/{path}` | yes | FoldersResource.deleteFile | `dss folder delete-file` |  |
| `POST` | `/projects/{projectKey}/managedfolders/{folderId}/contents/{path}` | yes | FoldersResource.upload | `dss folder upload` |  |

### Recipes (7/7)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/recipes/` | yes | ProjectsResource.map, RecipesResource.list | `dss project map`, `dss recipe create`, `dss recipe list` |  |
| `POST` | `/projects/{projectKey}/recipes/` | yes | RecipesResource.create | `dss recipe create` |  |
| `GET` | `/projects/{projectKey}/recipes/{recipeName}` | yes | RecipesResource.clone, RecipesResource.download, RecipesResource.resolveRunOutputs, RecipesResource.run, RecipesResource.update, RecipesResource.validateGraph | `dss recipe add-input`, `dss recipe clone`, `dss recipe download`, `dss recipe remove-input`, `dss recipe run`, `dss recipe update`, `dss recipe validate-graph` |  |
| `PUT` | `/projects/{projectKey}/recipes/{recipeName}` | yes | RecipesResource.create, RecipesResource.replace, RecipesResource.setPayload | `dss recipe create`, `dss recipe restore`, `dss recipe set-payload` |  |
| `DELETE` | `/projects/{projectKey}/recipes/{recipeName}` | yes | RecipesResource.delete | `dss recipe delete` |  |
| `GET` | `/projects/{projectKey}/recipes/{recipeName}/metadata` | yes | RecipesResource.metadata | `dss recipe metadata` |  |
| `PUT` | `/projects/{projectKey}/recipes/{recipeName}/metadata` | yes | RecipesResource.setMetadata | `dss recipe metadata-set` |  |

### Streaming endpoints (8/8)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/streamingendpoints/` | yes | StreamingEndpointsResource.list | `dss streaming-endpoint list` |  |
| `POST` | `/projects/{projectKey}/streamingendpoints/` | yes | StreamingEndpointsResource.create | `dss streaming-endpoint create` |  |
| `POST` | `/projects/{projectKey}/streamingendpoints/managed` | yes | StreamingEndpointsResource.createManaged | `dss streaming-endpoint create-managed` |  |
| `GET` | `/projects/{projectKey}/streamingendpoints/{streamingEndpointId}` | yes | StreamingEndpointsResource.get, StreamingEndpointsResource.getSettings | `dss streaming-endpoint get` |  |
| `PUT` | `/projects/{projectKey}/streamingendpoints/{streamingEndpointId}` | yes | StreamingEndpointsResource.updateSettings | `dss streaming-endpoint update-settings` |  |
| `DELETE` | `/projects/{projectKey}/streamingendpoints/{streamingEndpointId}` | yes | StreamingEndpointsResource.delete | `dss streaming-endpoint delete` |  |
| `GET` | `/projects/{projectKey}/streamingendpoints/{streamingEndpointId}/schema` | yes | StreamingEndpointsResource.getSchema | `dss streaming-endpoint schema` |  |
| `PUT` | `/projects/{projectKey}/streamingendpoints/{streamingEndpointId}/schema` | yes | StreamingEndpointsResource.setSchema | `dss streaming-endpoint set-schema` |  |

### Continuous activities (4/4)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/continuous-activities/` | yes | ContinuousActivitiesResource.list | `dss continuous-activity list` |  |
| `GET` | `/projects/{projectKey}/continuous-activities/{recipeId}` | yes | ContinuousActivitiesResource.getStatus, ContinuousActivitiesResource.stop | `dss continuous-activity status`, `dss continuous-activity stop` |  |
| `POST` | `/projects/{projectKey}/continuous-activities/{recipeId}/start` | yes | ContinuousActivitiesResource.start | `dss continuous-activity start` |  |
| `POST` | `/projects/{projectKey}/continuous-activities/{recipeId}/stop` | yes | ContinuousActivitiesResource.stop | `dss continuous-activity stop` |  |

### Webapps (7/7)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/webapps/` | yes | WebappsResource.list | `dss webapp list` |  |
| `GET` | `/projects/{projectKey}/webapps/{webappId}` | yes | WebappsResource.getSettings, WebappsResource.updateSettings | `dss webapp get-settings`, `dss webapp update-settings` |  |
| `PUT` | `/projects/{projectKey}/webapps/{webappId}` | yes | WebappsResource.updateSettings | `dss webapp update-settings` |  |
| `POST` | `/projects/{projectKey}/webapps/{webappId}/actions/trust{?trustForEverybody}` | yes | WebappsResource.trust | `dss webapp trust` |  |
| `PUT` | `/projects/{projectKey}/webapps/{webappId}/backend/actions/restart` | yes | WebappsResource.restartBackendAndWait, WebappsResource.startOrRestartBackend | `dss webapp restart-backend` |  |
| `PUT` | `/projects/{projectKey}/webapps/{webappId}/backend/actions/stop` | yes | WebappsResource.stopBackend | `dss webapp stop-backend` |  |
| `GET` | `/projects/{projectKey}/webapps/{webappId}/backend/state` | yes | WebappsResource.getBackendState | `dss webapp backend-state` |  |

### Notebooks (8/8)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/jupyter-notebooks/{?active}` | yes | NotebooksResource.listJupyter, NotebooksResource.unloadJupyterAll | `dss notebook list-jupyter`, `dss notebook unload-jupyter` |  |
| `GET` | `/projects/{projectKey}/jupyter-notebooks/{notebookName}` | yes | NotebooksResource.getJupyter | `dss notebook clear-jupyter-outputs`, `dss notebook delete-jupyter`, `dss notebook get-jupyter`, `dss notebook save-jupyter` |  |
| `PUT` | `/projects/{projectKey}/jupyter-notebooks/{notebookName}` | yes | NotebooksResource.saveJupyter | `dss notebook save-jupyter` | CLI route goes through a helper that calls this SDK method (NotebooksResource.saveOrCreateJupyter). |
| `POST` | `/projects/{projectKey}/jupyter-notebooks/{notebookName}` | yes | NotebooksResource.createJupyter | `dss notebook save-jupyter` | CLI route goes through a helper that calls this SDK method (NotebooksResource.saveOrCreateJupyter). |
| `DELETE` | `/projects/{projectKey}/jupyter-notebooks/{notebookName}` | yes | NotebooksResource.deleteJupyter | `dss notebook delete-jupyter` |  |
| `DELETE` | `/projects/{projectKey}/jupyter-notebooks/{notebookName}/outputs` | yes | NotebooksResource.clearJupyterOutputs | `dss notebook clear-jupyter-outputs` |  |
| `GET` | `/projects/{projectKey}/jupyter-notebooks/{notebookName}/sessions` | yes | NotebooksResource.listJupyterSessions | `dss notebook sessions-jupyter`, `dss notebook unload-jupyter` |  |
| `DELETE` | `/projects/{projectKey}/jupyter-notebooks/{notebookName}/sessions/{sessionId}` | yes | NotebooksResource.unloadJupyter | `dss notebook unload-jupyter` |  |

### Macros (6/6)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/runnables/` | yes | MacrosResource.list | `dss macro list` |  |
| `GET` | `/projects/{projectKey}/runnables/{runnableType}` | yes | MacrosResource.definition | `dss macro get` |  |
| `POST` | `/projects/{projectKey}/runnables/{runnableType}{?wait}` | yes | MacrosResource.run | `dss macro run` |  |
| `POST` | `/projects/{projectKey}/runnables/{runnableType}/abort/{run}` | yes | MacrosResource.abort | `dss macro abort` |  |
| `GET` | `/projects/{projectKey}/runnables/{runnableType}/state/{run}` | yes | MacrosResource.state | `dss macro state` |  |
| `GET` | `/projects/{projectKey}/runnables/{runnableType}/result/{run}` | yes | MacrosResource.result | `dss macro result` |  |

### Long tasks (3/3)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/futures/{?allUsers}{?withScenarios}` | yes | FuturesResource.list | `dss future list` |  |
| `GET` | `/futures/{jobId}{?peek}` | yes | FuturesResource.get, FuturesResource.peek, FuturesResource.state, FuturesResource.wait | `dss app create-instance`, `dss app delete-instance`, `dss future get`, `dss future peek`, `dss future wait` |  |
| `DELETE` | `/futures/{jobId}` | yes | FuturesResource.abort | `dss future abort` |  |

### Meanings (4/4)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/meanings/` | yes | MeaningsResource.list | `dss meaning list` |  |
| `POST` | `/meanings` | yes | MeaningsResource.create | `dss meaning create` |  |
| `GET` | `/meanings/{meaningId}` | yes | MeaningsResource.get | `dss meaning delete`, `dss meaning get` |  |
| `PUT` | `/meanings/{meaningId}` | yes | MeaningsResource.update | `dss meaning update` |  |

### Plugins (33/33)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/plugins/` | yes | PluginsResource.list | `dss plugin list` |  |
| `POST` | `/plugins/actions/installFromZip` | yes | PluginsResource.installFromZip | `dss plugin install-from-zip` |  |
| `POST` | `/plugins/actions/installFromStore` | yes | PluginsResource.installFromStore | `dss plugin install-from-store` |  |
| `POST` | `/plugins/actions/installFromGit` | yes | PluginsResource.installFromGit | `dss plugin install-from-git` |  |
| `GET` | `/plugins/{pluginId}/download` | yes | PluginsResource.download | `dss plugin download` |  |
| `POST` | `/plugins/{pluginId}/actions/updateFromZip` | yes | PluginsResource.updateFromZip | `dss plugin update-from-zip` |  |
| `POST` | `/plugins/{pluginId}/actions/updateFromStore` | yes | PluginsResource.updateFromStore | `dss plugin update-from-store` |  |
| `POST` | `/plugins/actions/updateFromGit` | yes | PluginsResource.updateFromGit | `dss plugin update-from-git` | The DSS 15 reference lists /plugins/actions/updateFromGit without pluginId, but that route answers 404 on live DSS 15; the server serves the per-plugin route used by the official Python client: /plugins/{pluginId}/actions/updateFromGit. Path/verb deviation: SDK sends `POST /plugins/{pluginId}/actions/updateFromGit`. The REST page omits the plugin id segment and that route answered 404 on the DSS 15.0.1 trial; the per-plugin route is the one the official Python client (DSSPlugin.update_from_git) calls. |
| `GET` | `/plugins/{pluginId}/settings{?projectKey}` | yes | PluginsResource.getSettings | `dss plugin settings-get` |  |
| `POST` | `/plugins/{pluginId}/settings{?projectKey}` | yes | PluginsResource.setSettings | `dss plugin settings-set` |  |
| `POST` | `/plugins/{pluginId}/code-env/actions/create` | yes | PluginsResource.createCodeEnv | `dss plugin code-env-create` |  |
| `POST` | `/plugins/{pluginId}/code-env/actions/update` | yes | PluginsResource.updateCodeEnv | `dss plugin code-env-update` |  |
| `POST` | `/plugins/{pluginId}/actions/moveToDev` | yes | PluginsResource.moveToDev | `dss plugin move-to-dev` |  |
| `GET` | `/plugins/{pluginId}/actions/listUsages{?projectKey}` | yes | PluginsResource.listUsages | `dss plugin usages` |  |
| `POST` | `/plugins/{pluginId}/actions/delete` | yes | PluginsResource.delete | `dss plugin delete` |  |
| `POST` | `/plugins/actions/createDev` | yes | PluginsResource.createDev | `dss plugin create-dev` |  |
| `GET` | `/plugins/{pluginId}/gitRemote` | yes | PluginsResource.getGitRemote | `dss plugin get-git-remote` |  |
| `POST` | `/plugins/{pluginId}/gitRemote` | yes | PluginsResource.setGitRemote | `dss plugin set-git-remote` |  |
| `DELETE` | `/plugins/{pluginId}/gitRemote` | yes | PluginsResource.deleteGitRemote | `dss plugin delete-git-remote` |  |
| `GET` | `/plugins/{pluginId}/gitBranches` | yes | PluginsResource.listGitBranches | `dss plugin git-branches` | The matrix previously listed this row as POST; the page and the SDK use GET. |
| `POST` | `/plugins/{pluginId}/actions/push` | yes | PluginsResource.push | `dss plugin push` |  |
| `POST` | `/plugins/{pluginId}/actions/pullRebase` | yes | PluginsResource.pull | `dss plugin pull` |  |
| `POST` | `/plugins/{pluginId}/actions/fetch` | yes | PluginsResource.fetch | `dss plugin fetch` |  |
| `POST` | `/plugins/{pluginId}/actions/resetToLocalHeadState` | yes | PluginsResource.resetToLocalHeadState | `dss plugin reset-local` |  |
| `POST` | `/plugins/{pluginId}/actions/resetToRemoteHeadState` | yes | PluginsResource.resetToRemoteHeadState | `dss plugin reset-remote` |  |
| `GET` | `/plugins/{pluginId}/contents/` | yes | PluginsResource.listContents | `dss plugin contents-list` |  |
| `GET` | `/plugins/{pluginId}/contents/{path}` | yes | PluginsResource.downloadFile, PluginsResource.getFile, PluginsResource.getFileBytes | `dss plugin contents-get` |  |
| `GET` | `/plugins/{pluginId}/details/{path}` | yes | PluginsResource.getFileDetails | `dss plugin details` |  |
| `POST` | `/plugins/{pluginId}/contents/{path}` | yes | PluginsResource.putFile | `dss plugin contents-put` |  |
| `DELETE` | `/plugins/{pluginId}/contents/{path}` | yes | PluginsResource.deleteFile | `dss plugin contents-delete` |  |
| `POST` | `/plugins/{pluginId}/folders/{path}` | yes | PluginsResource.addFolder | `dss plugin folder-add` |  |
| `POST` | `/plugins/{pluginId}/contents-actions/rename` | yes | PluginsResource.rename | `dss plugin rename` |  |
| `POST` | `/plugins/{pluginId}/contents-actions/move` | yes | PluginsResource.move | `dss plugin move` |  |

### Libraries (7/7)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/libraries/contents/` | yes | ProjectLibraryResource.addFolder, ProjectLibraryResource.hasLibraryItem, ProjectLibraryResource.listContents | `dss project-library create-file`, `dss project-library create-folder`, `dss project-library list` |  |
| `GET` | `/projects/{projectKey}/libraries/contents/{path}` | yes | ProjectLibraryResource.addFile, ProjectLibraryResource.getFile | `dss project-library create-file`, `dss project-library get` |  |
| `POST` | `/projects/{projectKey}/libraries/contents/{path}` | yes | ProjectLibraryResource.addFile, ProjectLibraryResource.addFolder, ProjectLibraryResource.addOrUpdateFile | `dss project-library create-file`, `dss project-library create-folder`, `dss project-library put` |  |
| `DELETE` | `/projects/{projectKey}/libraries/contents/{path}` | yes | ProjectLibraryResource.deleteFile | `dss project-library delete` |  |
| `POST` | `/projects/{projectKey}/libraries/folders/{path}` | yes | ProjectLibraryResource.addFolder | `dss project-library create-folder` |  |
| `POST` | `/projects/{projectKey}/libraries/contents-actions/rename` | yes | ProjectLibraryResource.rename | `dss project-library rename` |  |
| `POST` | `/projects/{projectKey}/libraries/contents-actions/move` | yes | ProjectLibraryResource.move | `dss project-library move` |  |

### API Services (6/6)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/apiservices/` | yes | ApiServicesResource.list | `dss api-service list` |  |
| `GET` | `/projects/{projectKey}/apiservices/{serviceId}/packages/` | yes | ApiServicesResource.listPackages | `dss api-service list-packages` |  |
| `GET` | `/projects/{projectKey}/apiservices/{serviceId}/packages/{packageId}/archive` | yes | ApiServicesResource.downloadPackageArchive | `dss api-service download-package` |  |
| `POST` | `/projects/{projectKey}/apiservices/{serviceId}/packages/{packageId}` | yes | ApiServicesResource.createPackage | `dss api-service create-package` |  |
| `DELETE` | `/projects/{projectKey}/apiservices/{serviceId}/packages/{packageId}` | yes | ApiServicesResource.deletePackage | `dss api-service delete-package` |  |
| `POST` | `/projects/{projectKey}/apiservices/{serviceId}/packages/{packageId}/publish{?publishedServiceId}` | yes | ApiServicesResource.publishPackage | `dss api-service publish-package` |  |

### Bundles, Design-side (6/6)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/bundles/exported` | yes | BundlesResource.listExported | `dss bundle list-exported` |  |
| `GET` | `/projects/{projectKey}/bundles/exported/{bundleId}` | yes | BundlesResource.getExported | `dss bundle get-exported` |  |
| `GET` | `/projects/{projectKey}/bundles/exported/{bundleId}/archive` | yes | BundlesResource.downloadExportedArchive | `dss bundle download-exported` |  |
| `PUT` | `/projects/{projectKey}/bundles/exported/` | yes | BundlesResource.exportBundle | `dss bundle export` | Path-shape drift: official "Create a new bundle" is PUT /projects/{projectKey}/bundles/exported/ with bundleId in the body; the SDK PUTs /bundles/exported/{bundleId} (id in path) and also forwards releaseNotes/evaluateProjectStandardsChecks query params. Path/verb deviation: SDK sends `PUT /projects/{projectKey}/bundles/exported/{bundleId}`. The REST page documents the bare collection URI; the official Python client (DSSProject.export_bundle) carries bundleId in the path. |
| `DELETE` | `/projects/{projectKey}/bundles/exported/` | yes | BundlesResource.deleteExported | `dss bundle delete-exported` | Path-shape drift: official "Delete an exported bundle" documents DELETE /bundles/exported/ with bundleId in the body; the SDK DELETEs /bundles/exported/{bundleId}. Path/verb deviation: SDK sends `DELETE /projects/{projectKey}/bundles/exported/{bundleId}`. The REST page documents the bare collection URI; the official Python client (DSSProject.delete_exported_bundle) carries bundleId in the path. |
| `POST` | `/projects/{projectKey}/bundles/{bundleId}/publish{?publishedProjectKey}` | yes | BundlesResource.publish | `dss bundle publish` |  |

### Bundles, Automation-side (7/7)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/bundles/imported` | yes | BundlesResource.listImported | `dss bundle list-imported` |  |
| `POST` | `/projects/{projectKey}/bundles/imported/actions/importFromArchive{?archivePath}` | yes | BundlesResource.importFromArchive | `dss bundle import-from-archive` |  |
| `POST` | `/projects/{projectKey}/bundles/imported/{bundleId}/actions/preload` | yes | BundlesResource.preload | `dss bundle preload` |  |
| `POST` | `/projects/{projectKey}/bundles/imported/{bundleId}/actions/activate` | yes | BundlesResource.activate | `dss bundle activate` |  |
| `POST` | `/projectsFromBundle/{?projectFolderId}` | yes | BundlesResource.createProjectFromBundle | `dss bundle create-project` | Multipart `file` upload (dataikuapi `create_project_from_bundle_archive`); Automation node, global admin. |
| `POST` | `/projectsFromBundle/fromArchive{?archivePath,projectFolderId}` | yes | BundlesResource.createProjectFromBundle | `dss bundle create-project` | Automation node, global admin; the archive must already be on the node host. |
| `POST` | `/projects/{projectKey}/bundles/imported/actions/importFromStream` | yes | BundlesResource.importFromStream | `dss bundle import-from-stream` |  |

### Project Deployer (24/24)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/project-deployer/deployments` | yes | ProjectDeployerResource.listDeployments | `dss project-deployer list-deployments` |  |
| `GET` | `/project-deployer/deployments/{deploymentId}` | yes | ProjectDeployerResource.getDeployment | `dss project-deployer get-deployment` |  |
| `POST` | `/project-deployer/deployments` | yes | ProjectDeployerResource.createDeployment | `dss project-deployer create-deployment` |  |
| `DELETE` | `/project-deployer/deployments/{deploymentId}` | yes | ProjectDeployerResource.deleteDeployment | `dss project-deployer delete-deployment` |  |
| `GET` | `/project-deployer/deployments/{deploymentId}/settings` | yes | ProjectDeployerResource.getDeploymentSettings | `dss project-deployer deployment-settings` |  |
| `PUT` | `/project-deployer/deployments/{deploymentId}/settings` | yes | ProjectDeployerResource.saveDeploymentSettings | `dss project-deployer save-deployment-settings` |  |
| `GET` | `/project-deployer/deployments/{deploymentId}/status` | yes | ProjectDeployerResource.getDeploymentStatus | `dss project-deployer deployment-status` |  |
| `GET` | `/project-deployer/deployments/{deploymentId}/governance-status` | yes | ProjectDeployerResource.getGovernanceStatus | `dss project-deployer governance-status` | Optional `bundleId` query parameter as dataikuapi sends it. |
| `POST` | `/project-deployer/deployments/{deploymentId}/actions/update` | yes | ProjectDeployerResource.startUpdate | `dss project-deployer deploy` |  |
| `GET` | `/project-deployer/projects` | yes | ProjectDeployerResource.listProjects | `dss project-deployer list-projects` |  |
| `GET` | `/project-deployer/projects/{projectKey}` | yes | ProjectDeployerResource.getProjectStatus | `dss project-deployer project-status` |  |
| `POST` | `/project-deployer/projects` | yes | ProjectDeployerResource.createProject | `dss project-deployer create-project` |  |
| `DELETE` | `/project-deployer/projects/{projectKey}` | yes | ProjectDeployerResource.deleteProject | `dss project-deployer delete-project` |  |
| `GET` | `/project-deployer/projects/settings` | yes | ProjectDeployerResource.getProjectSettings | `dss project-deployer project-settings` | The docs omit the project key; the SDK calls `/project-deployer/projects/{projectKey}/settings` like dataikuapi `DSSProjectDeployerProject.get_settings`. Path/verb deviation: SDK sends `GET /project-deployer/projects/{publishedProjectKey}/settings`. The REST page omits the project key segment; the official Python client (DSSProjectDeployerProject.get_settings) sends it. |
| `PUT` | `/project-deployer/projects/{projectKey}/settings` | yes | ProjectDeployerResource.saveProjectSettings | `dss project-deployer save-project-settings` |  |
| `POST` | `/project-deployer/projects/bundles{?projectKey}{?filePart}` | yes | ProjectDeployerResource.uploadBundle | `dss project-deployer upload-bundle` |  |
| `DELETE` | `/project-deployer/projects/{projectKey}/bundles/{bundleId}` | yes | ProjectDeployerResource.deleteBundle | `dss project-deployer delete-bundle` |  |
| `GET` | `/project-deployer/stages` | yes | ProjectDeployerResource.listStages | `dss project-deployer list-stages` | Documented as `GET /project-deployer/stages`, as dataikuapi `list_stages` calls it. |
| `GET` | `/project-deployer/infras` | yes | ProjectDeployerResource.listInfras | `dss project-deployer list-infras` |  |
| `GET` | `/project-deployer/infras/{infraId}` | yes | ProjectDeployerResource.getInfra | `dss project-deployer get-infra` |  |
| `POST` | `/project-deployer/infras` | yes | ProjectDeployerResource.createInfra | `dss project-deployer create-infra` | Documented as `POST /project-deployer/infras` (the earlier `/projects/infras` transcription was wrong); the existing create-infra already used the documented path, matching dataikuapi `create_infra`. |
| `GET` | `/project-deployer/infras/{infraId}/settings` | yes | ProjectDeployerResource.getInfraSettings | `dss project-deployer infra-settings` |  |
| `PUT` | `/project-deployer/infras/{infraId}/settings` | yes | ProjectDeployerResource.saveInfraSettings | `dss project-deployer save-infra-settings` |  |
| `DELETE` | `/project-deployer/infras/{infraId}` | yes | ProjectDeployerResource.deleteInfra | `dss project-deployer delete-infra` |  |

### Wiki (5/5)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/wiki/` | yes | WikiResource.list, WikiResource.settings | `dss wiki create`, `dss wiki list`, `dss wiki settings`, `dss wiki update-settings` |  |
| `PUT` | `/projects/{projectKey}/wiki/` | yes | WikiResource.updateSettings | `dss wiki update-settings` |  |
| `POST` | `/projects/{projectKey}/wiki/` | yes | WikiResource.create | `dss wiki create` |  |
| `GET` | `/projects/{projectKey}/wiki/{articleId}` | yes | WikiResource.delete, WikiResource.get, WikiResource.update | `dss wiki attach`, `dss wiki delete`, `dss wiki detach`, `dss wiki get`, `dss wiki update` |  |
| `PUT` | `/projects/{projectKey}/wiki/{articleId}` | yes | WikiResource.update | `dss wiki update` |  |

### Discussions (5/5)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/discussions/{objectType}/{objectId}/` | yes | DiscussionsResource.list | `dss discussion list` |  |
| `POST` | `/projects/{projectKey}/discussions/{objectType}/{objectId}/` | yes | DiscussionsResource.create | `dss discussion create` |  |
| `GET` | `/projects/{projectKey}/discussions/{objectType}/{objectId}/{discussionId}` | yes | DiscussionsResource.get | `dss discussion get`, `dss discussion update` |  |
| `PUT` | `/projects/{projectKey}/discussions/{objectType}/{objectId}/{discussionId}` | yes | DiscussionsResource.update | `dss discussion update` |  |
| `POST` | `/projects/{projectKey}/discussions/{objectType}/{objectId}/{discussionId}/replies/` | yes | DiscussionsResource.reply | `dss discussion reply` |  |

### Dashboards (6/6)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/dashboards/` | yes | DashboardsResource.list | `dss dashboard create`, `dss dashboard list` |  |
| `POST` | `/projects/{projectKey}/dashboards/` | yes | DashboardsResource.create | `dss dashboard create` |  |
| `GET` | `/projects/{projectKey}/dashboards/{dashboardId}` | yes | DashboardsResource.get, DashboardsResource.update | `dss dashboard delete`, `dss dashboard get`, `dss dashboard update` |  |
| `PUT` | `/projects/{projectKey}/dashboards/{dashboardId}` | yes | DashboardsResource.update | `dss dashboard update` |  |
| `DELETE` | `/projects/{projectKey}/dashboards/{dashboardId}` | yes | DashboardsResource.delete | `dss dashboard delete` |  |
| `POST` | `/projects/{projectKey}/dashboards/{dashboardId}/actions/export` | yes | DashboardsResource.export | `dss dashboard export` | The SDK sends /actions/export (the earlier `/action/export` path was the defect). |

### Insights (5/5)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/insights/` | yes | InsightsResource.list | `dss insight create`, `dss insight list` |  |
| `POST` | `/projects/{projectKey}/insights/` | yes | InsightsResource.create | `dss insight create` |  |
| `GET` | `/projects/{projectKey}/insights/{insightId}` | yes | InsightsResource.get | `dss insight delete`, `dss insight get`, `dss insight update` |  |
| `POST` | `/projects/{projectKey}/insights/{insightId}` | yes | InsightsResource.update | `dss insight update` |  |
| `DELETE` | `/projects/{projectKey}/insights/{insightId}` | yes | InsightsResource.delete | `dss insight delete` |  |

### SQL queries (3/3)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `POST` | `/sql/queries/` | yes | SqlResource.query, SqlResource.startQuery | `dss sql query` |  |
| `GET` | `/sql/queries/{queryId}/stream{?format}{?formatParams}` | yes | SqlResource.streamResults | `dss sql query` | CLI route goes through a helper that calls this SDK method (SqlResource.query). |
| `GET` | `/sql/queries/{queryId}/finish-streaming` | yes | SqlResource.finishStreaming | `dss sql query` | CLI route goes through a helper that calls this SDK method (SqlResource.query). |

### Connections (7/7)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/admin/connections` | yes | ConnectionsResource.adminList | `dss connection admin-list` |  |
| `POST` | `/admin/connections` | yes | ConnectionsResource.adminCreate | `dss connection create` |  |
| `GET` | `/admin/connections/{connectionName}` | yes | ConnectionsResource.adminGet | `dss connection delete`, `dss connection get`, `dss connection update` | Config read stays on the admin path per docs. TEST-ROUTE DRIFT (documented): the official REST page has no connection-test route (the GET /admin/connections/{connectionName} entries are ambiguous); the official Python client (dataikuapi/dss/connection.py, DSSConnection.test, master) uses GET /public/api/connections/{name}/test — connections-admin uses the Python-verified /test route for testing, and the admin path for config read. |
| `PUT` | `/admin/connections/{connectionName}` | yes | ConnectionsResource.adminUpdate | `dss connection update` |  |
| `DELETE` | `/admin/connections/{connectionName}` | yes | ConnectionsResource.adminDelete | `dss connection delete` |  |
| `GET` | `/admin/connections/{connectionName}` | yes | ConnectionsResource.adminGet | `dss connection delete`, `dss connection get`, `dss connection update` | Config read stays on the admin path per docs. TEST-ROUTE DRIFT (documented): the official REST page has no connection-test route (the GET /admin/connections/{connectionName} entries are ambiguous); the official Python client (dataikuapi/dss/connection.py, DSSConnection.test, master) uses GET /public/api/connections/{name}/test — connections-admin uses the Python-verified /test route for testing, and the admin path for config read. Docs duplication: documented twice on the official page (anchors -get and -get-1); both entries kept. |
| `GET` | `/connections/get-names/{?type}` | yes | ConnectionsResource.infer, ConnectionsResource.list | `dss connection infer`, `dss connection list` |  |

### Security (25/25)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/admin/users/{?connected}` | yes | UsersResource.list | `dss user list` |  |
| `POST` | `/admin/users` | yes | UsersResource.create | `dss user create` |  |
| `GET` | `/admin/users/{login}` | yes | UsersResource.get | `dss user delete`, `dss user get`, `dss user update` |  |
| `PUT` | `/admin/users/{login}` | yes | UsersResource.update | `dss user update` |  |
| `DELETE` | `/admin/users/{login}` | yes | UsersResource.delete | `dss user delete` |  |
| `POST` | `/admin/users/{login}/actions/resync` | yes | UsersResource.resync | `dss user resync` |  |
| `POST` | `/admin/users/actions/resync-multi` | yes | UsersResource.resyncMulti | `dss user resync-multi` |  |
| `GET` | `/admin/external-users` | yes | UsersResource.externalUsers | `dss user external-users` | The SDK GETs /admin/external-users (REST page, Python client); only on a 404 it repeats once on the v14 route /admin/users/actions/external-users. Other statuses never fall back. |
| `GET` | `/admin/external-groups` | yes | UsersResource.externalGroups | `dss user external-groups` | The SDK GETs /admin/external-groups (REST page, Python client); only on a 404 it repeats once on the v14 route /admin/users/actions/external-groups. Other statuses never fall back. |
| `POST` | `/admin/users/actions/provision` | yes | UsersResource.provision | `dss user provision` |  |
| `GET` | `/admin/users-activity` | yes | UsersResource.activityAll | `dss user activity` |  |
| `GET` | `/admin/users/{login}/activity` | yes | UsersResource.activity | `dss user activity-get` |  |
| `GET` | `/admin/groups` | yes | GroupsResource.list | `dss group list` |  |
| `POST` | `/admin/groups` | yes | GroupsResource.create | `dss group create` |  |
| `GET` | `/admin/groups/{groupname}` | yes | GroupsResource.get | `dss group delete`, `dss group get`, `dss group update` |  |
| `PUT` | `/admin/groups/{groupname}` | yes | GroupsResource.update | `dss group update` |  |
| `DELETE` | `/admin/groups/{groupname}` | yes | GroupsResource.delete | `dss group delete` |  |
| `GET` | `/admin/code-envs` | yes | CodeEnvsResource.list | `dss code-env create`, `dss code-env list` |  |
| `POST` | `/admin/code-envs/{envLang}/{envName}` | yes | CodeEnvsResource.create | `dss code-env create` |  |
| `GET` | `/admin/code-envs/{envLang}/{envName}` | yes | CodeEnvsResource.get, CodeEnvsResource.getDefinition, CodeEnvsResource.setDefinition, CodeEnvsResource.setPackages | `dss code-env delete`, `dss code-env get`, `dss code-env get-definition`, `dss code-env set-definition`, `dss code-env set-packages` |  |
| `PUT` | `/admin/code-envs/{envLang}/{envName}` | yes | CodeEnvsResource.setDefinition | `dss code-env set-definition` |  |
| `DELETE` | `/admin/code-envs/{envLang}/{envName}` | yes | CodeEnvsResource.delete | `dss code-env delete` |  |
| `POST` | `/admin/code-envs/packages{?forceRebuildEnv}` | yes | CodeEnvsResource.updatePackages | `dss code-env update-packages` | Path/verb deviation: SDK sends `POST /admin/code-envs/{envLang}/{envName}/packages{?forceRebuildEnv}{?versionToUpdate}{?wait}`. The REST page omits the envLang/envName segments; the official Python client (DSSCodeEnv.update_packages) sends them. |
| `POST` | `/admin/code-envs/jupyter{?active}` | yes | CodeEnvsResource.setJupyterSupport | `dss code-env set-jupyter` | Path/verb deviation: SDK sends `POST /admin/code-envs/{envLang}/{envName}/jupyter{?active}{?wait}`. The REST page omits the envLang/envName segments; the official Python client (DSSCodeEnv.set_jupyter_support) sends them. |
| `GET` | `/admin/llm-cost-limiting/counters` | yes | AdminResource.getLlmCostLimitingCounters | `dss admin get-llm-cost-counters` |  |

### DSS administration (18/18)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/admin/general-settings` | yes | AdminResource.getGeneralSettings | `dss admin get-general-settings`, `dss admin save-general-settings` |  |
| `PUT` | `/admin/general-settings` | yes | AdminResource.saveGeneralSettings | `dss admin save-general-settings` |  |
| `GET` | `/admin/global-tag-categories` | yes | GlobalTagsResource.listCategories | `dss global-tag list` |  |
| `POST` | `/admin/global-tag-categories` | yes | GlobalTagsResource.createCategory | `dss global-tag create` |  |
| `GET` | `/admin/global-tag-categories/{categoryName}` | yes | GlobalTagsResource.getCategory | `dss global-tag delete`, `dss global-tag get` |  |
| `PUT` | `/admin/global-tag-categories/{categoryName}` | yes | GlobalTagsResource.updateCategory | `dss global-tag update` |  |
| `DELETE` | `/admin/global-tag-categories/{?deletionMode}{?reassignTo}` | yes | GlobalTagsResource.deleteCategory | `dss global-tag delete` | Path/verb deviation: SDK sends `DELETE /admin/global-tag-categories/{categoryName}{?deletionMode}{?reassignTo}`. The REST page prints the route without the category name; the SDK sends it (the page files the entry under the {categoryName} resource). |
| `POST` | `/admin/global-tag-categories/{categoryName}/tags` | yes | GlobalTagsResource.createTag | `dss global-tag create-tag` |  |
| `GET` | `/admin/global-tag-categories/{categoryName}/tags/{tagName}` | yes | GlobalTagsResource.getTag | `dss global-tag delete-tag`, `dss global-tag get-tag` |  |
| `PUT` | `/admin/global-tag-categories/{categoryName}/tags/{tagName}` | yes | GlobalTagsResource.updateTag | `dss global-tag update-tag` |  |
| `DELETE` | `/admin/global-tag-categories/tags/{?deletionMode}{?reassignTo}` | yes | GlobalTagsResource.deleteTag | `dss global-tag delete-tag` | Path/verb deviation: SDK sends `DELETE /admin/global-tag-categories/{categoryName}/tags/{tagName}{?deletionMode}{?reassignTo}`. The REST page prints the route without category and tag names; the SDK sends both (the page files the entry under the {categoryName}/tags/{tagName} resource). |
| `GET` | `/admin/logs` | yes | AdminResource.listLogs | `dss admin list-logs` |  |
| `GET` | `/admin/logs/{name}` | yes | AdminResource.getLog | `dss admin get-log` |  |
| `POST` | `/admin/audit/custom/{customMsgType}` | yes | AdminResource.logCustomAuditEvent | `dss admin add-audit-event` |  |
| `GET` | `/admin/variables` | yes | AdminResource.getGlobalVariables | `dss admin get-variables`, `dss admin save-variables` |  |
| `PUT` | `/admin/variables` | yes | AdminResource.saveGlobalVariables | `dss admin save-variables` |  |
| `GET` | `/admin/licensing/status` | yes | AdminResource.getLicenseStatus | `dss admin get-license-status` |  |
| `POST` | `/admin/licensing/license` | yes | AdminResource.setLicense | `dss admin set-license` |  |

### Internal Metrics (2/2)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/internal-metrics` | yes | AdminResource.getInternalMetrics | `dss admin get-internal-metrics` |  |
| `GET` | `/metrics-prometheus` | yes | AdminResource.getPrometheusMetrics | `dss admin get-prometheus-metrics` |  |

### Model Comparisons (5/5)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/modelcomparisons` | yes | ModelComparisonsResource.list | `dss model-comparison list` |  |
| `GET` | `/projects/{projectKey}/modelcomparisons/{mcId}` | yes | ModelComparisonsResource.get | `dss model-comparison delete`, `dss model-comparison get` |  |
| `POST` | `/projects/{projectKey}/modelcomparisons` | yes | ModelComparisonsResource.create | `dss model-comparison create` |  |
| `PUT` | `/projects/{projectKey}/modelcomparisons/` | yes | ModelComparisonsResource.update | `dss model-comparison update` | Path/verb deviation: SDK sends `PUT /projects/{projectKey}/modelcomparisons/{comparisonId}`. The REST page renders Update as the bare collection URI; the SDK PUTs the item route /modelcomparisons/{comparisonId}, the item-route PUT the official Python client uses for comparison settings. |
| `DELETE` | `/projects/{projectKey}/modelcomparisons/{mcId}` | yes | ModelComparisonsResource.delete | `dss model-comparison delete` |  |

### Evaluation Comparisons (5/5)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/projects/{projectKey}/evaluationcomparisons` | yes | EvaluationComparisonsResource.list | `dss evaluation-comparison list` |  |
| `GET` | `/projects/{projectKey}/evaluationcomparisons/{comparisonId}` | yes | EvaluationComparisonsResource.get | `dss evaluation-comparison delete`, `dss evaluation-comparison get` |  |
| `POST` | `/projects/{projectKey}/evaluationcomparisons` | yes | EvaluationComparisonsResource.create | `dss evaluation-comparison create` |  |
| `PUT` | `/projects/{projectKey}/evaluationcomparisons/` | yes | EvaluationComparisonsResource.update | `dss evaluation-comparison update` | Path/verb deviation: SDK sends `PUT /projects/{projectKey}/evaluationcomparisons/{comparisonId}`. The REST page renders Update as the bare collection URI; the SDK PUTs the item route /evaluationcomparisons/{comparisonId}, as the official Python client (DSSEvaluationComparisonSettings.save) does. |
| `DELETE` | `/projects/{projectKey}/evaluationcomparisons/{comparisonId}` | yes | EvaluationComparisonsResource.delete | `dss evaluation-comparison delete` |  |

### Feature Store (1/1)

| Method | Official URI | Status | SDK method(s) | CLI actions | Notes |
|---|---|---|---|---|---|
| `GET` | `/publicapi/feature-store/feature-groups` | yes | FeatureStoreResource.listFeatureGroups | `dss feature-store list-feature-groups` | Path/verb deviation: SDK sends `GET /public/api/feature-store/feature-groups`. The REST page prints the base as /publicapi/...; that path answers 404 on DSS 15.0.1 and the official Python client (DSSFeatureStore.list_feature_groups) calls /feature-store/feature-groups under /public/api. |

## Known documentation drift (confirmed)

1. **Export project** (`GET /projects/{projectKey}/export{?exportUploads}{?exportManaged}{?exportAnalysisModels}{?exportSavedModels}`): SDK sends `POST /projects/{projectKey}/export (default); GET /projects/{projectKey}/export{?exportUploads}{?exportManaged}{?exportAnalysisModels}{?exportSavedModels} with { method: "GET" }`. ProjectsResource.exportArchive POSTs the options as a JSON body by default, as the official Python client (DSSProject.get_export_stream) does and as live DSS accepted; the documented GET form is available through the method option (dss project export --method GET). Evidence: dataikuapi/dss/project.py.
2. **Get column lineage** (`GET /projects/datasets/column-lineage{?columnName}{?maxDatasetCount}`): SDK sends `GET /projects/{projectKey}/datasets/{datasetName}/column-lineage{?columnName}{?maxDatasetCount}`. The REST page renders a route without the project and dataset segments; the SDK calls the dataset-scoped route used by the official Python client (DSSDataset.get_column_lineage). Evidence: dataikuapi/dss/dataset.py.
3. **Delete worksheet** (`DELETE /projects/{projectKey}/datasets/statistics/worksheets/{worksheetId}`): SDK sends `DELETE /projects/{projectKey}/datasets/{datasetName}/statistics/worksheets/{worksheetId}`. The REST page omits the dataset segment from this URI; the official Python client (DSSStatisticsWorksheet.delete) sends it. Evidence: dataikuapi/dss/statistics.py.
4. **Create a new bundle** (`PUT /projects/{projectKey}/bundles/exported/`): SDK sends `PUT /projects/{projectKey}/bundles/exported/{bundleId}`. The REST page documents the bare collection URI; the official Python client (DSSProject.export_bundle) carries bundleId in the path. Evidence: dataikuapi/dss/project.py.
5. **Delete an exported bundle** (`DELETE /projects/{projectKey}/bundles/exported/`): SDK sends `DELETE /projects/{projectKey}/bundles/exported/{bundleId}`. The REST page documents the bare collection URI; the official Python client (DSSProject.delete_exported_bundle) carries bundleId in the path. Evidence: dataikuapi/dss/project.py.
6. **Get project settings** (`GET /project-deployer/projects/settings`): SDK sends `GET /project-deployer/projects/{publishedProjectKey}/settings`. The REST page omits the project key segment; the official Python client (DSSProjectDeployerProject.get_settings) sends it. Evidence: dataikuapi/dss/projectdeployer.py.
7. **Update a plugin from Git** (`POST /plugins/actions/updateFromGit`): SDK sends `POST /plugins/{pluginId}/actions/updateFromGit`. The REST page omits the plugin id segment and that route answered 404 on the DSS 15.0.1 trial; the per-plugin route is the one the official Python client (DSSPlugin.update_from_git) calls. Evidence: dataikuapi/dss/plugin.py.
8. **Update code-env packages** (`POST /admin/code-envs/packages{?forceRebuildEnv}`): SDK sends `POST /admin/code-envs/{envLang}/{envName}/packages{?forceRebuildEnv}{?versionToUpdate}{?wait}`. The REST page omits the envLang/envName segments; the official Python client (DSSCodeEnv.update_packages) sends them. Evidence: dataikuapi/dss/admin.py.
9. **Update jupyter integration** (`POST /admin/code-envs/jupyter{?active}`): SDK sends `POST /admin/code-envs/{envLang}/{envName}/jupyter{?active}{?wait}`. The REST page omits the envLang/envName segments; the official Python client (DSSCodeEnv.set_jupyter_support) sends them. Evidence: dataikuapi/dss/admin.py.
10. **Update** (`PUT /projects/{projectKey}/modelcomparisons/`): SDK sends `PUT /projects/{projectKey}/modelcomparisons/{comparisonId}`. The REST page renders Update as the bare collection URI; the SDK PUTs the item route /modelcomparisons/{comparisonId}, the item-route PUT the official Python client uses for comparison settings. Evidence: dataikuapi/dss/evaluationcomparison.py (settings save PUTs the item route; DSSModelComparison inherits it); item route per src/resources/comparisons.ts.
11. **Update** (`PUT /projects/{projectKey}/evaluationcomparisons/`): SDK sends `PUT /projects/{projectKey}/evaluationcomparisons/{comparisonId}`. The REST page renders Update as the bare collection URI; the SDK PUTs the item route /evaluationcomparisons/{comparisonId}, as the official Python client (DSSEvaluationComparisonSettings.save) does. Evidence: dataikuapi/dss/evaluationcomparison.py (DSSEvaluationComparisonSettings.save).
12. **Delete category** (`DELETE /admin/global-tag-categories/{?deletionMode}{?reassignTo}`): SDK sends `DELETE /admin/global-tag-categories/{categoryName}{?deletionMode}{?reassignTo}`. The REST page prints the route without the category name; the SDK sends it (the page files the entry under the {categoryName} resource). Evidence: official REST page structure (src/resources/global-tags.ts).
13. **Delete tag** (`DELETE /admin/global-tag-categories/tags/{?deletionMode}{?reassignTo}`): SDK sends `DELETE /admin/global-tag-categories/{categoryName}/tags/{tagName}{?deletionMode}{?reassignTo}`. The REST page prints the route without category and tag names; the SDK sends both (the page files the entry under the {categoryName}/tags/{tagName} resource). Evidence: official REST page structure (src/resources/global-tags.ts).
14. **List Feature Groups** (`GET /publicapi/feature-store/feature-groups`): SDK sends `GET /public/api/feature-store/feature-groups`. The REST page prints the base as /publicapi/...; that path answers 404 on DSS 15.0.1 and the official Python client (DSSFeatureStore.list_feature_groups) calls /feature-store/feature-groups under /public/api. Evidence: dataikuapi/dss/feature_store.py.
15. **Saved model version deletion.** The page now documents `POST /projects/{projectKey}/savedmodels/{savedModelId}/actions/delete-versions`; the SDK sends exactly that, once, with no auto-retry (destructive). Earlier revisions of this matrix recorded a mutating GET from a stale render.
16. **Connection test.** The page has no unambiguous connection-test route; the official Python client (`DSSConnection.test`) uses `GET /public/api/connections/{name}/test`. The SDK/CLI use that route for testing and the documented admin path for config read.
17. **Project delete query.** The page documents `?dropData`; the SDK sends `clearManagedDatasets`/`clearOutputManagedFolders`/`clearJobAndScenarioLogs`/`wait` (recorded as drift on the row).
18. **Project list encoding.** The list endpoint is published as `GET /projects/{?tags}`; the SDK GETs `/projects/` and filters client-side.
19. **ML task re-guess verb.** The page documents `POST .../guess`; dataikuapi `DSSMLTask.guess` sends `PUT`. DSS 15 accepts both; the SDK uses the documented `POST`.

## SDK-only methods

SDK methods cited by the matrix that no CLI handler calls directly. Where a caller is listed, the CLI column of the row names the actions that reach the endpoint through it. `none` means no CLI action reaches the method; the endpoint is then served either by other CLI-backed methods listed on the same row.

| SDK method | Endpoints | Reached from CLI via |
|---|---|---|
| DataQualityResource.rules | `GET /projects/{projectKey}/datasets/{datasetName}/data-quality/rules` | DataQualityResource.listRules → `dss data-quality create-rule`, `dss data-quality rules` |
| FoldersResource.resolveId | `GET /projects/{projectKey}/managedfolders/` | none (reached only by other SDK methods or helpers) |
| FuturesResource.state | `GET /futures/{jobId}{?peek}` | FuturesResource.get → `dss future get`; FuturesResource.peek → `dss future peek` |
| JobsResource.buildOutputs | `POST /projects/{projectKey}/jobs` | JobsResource.build → `dss job build`; JobsResource.buildAndWait → `dss job build`, `dss job build-and-wait` |
| JobsResource.log | `GET /projects/{projectKey}/jobs/{jobId}/log{?activity}` | JobsResource.logFromUrl → `dss job log-url`; JobsResource.wait → `dss job monitor`, `dss job wait`, `dss job watch` |
| NotebooksResource.createJupyter | `POST /projects/{projectKey}/jupyter-notebooks/{notebookName}` | NotebooksResource.saveOrCreateJupyter → `dss notebook save-jupyter` |
| NotebooksResource.saveJupyter | `PUT /projects/{projectKey}/jupyter-notebooks/{notebookName}` | NotebooksResource.saveOrCreateJupyter → `dss notebook save-jupyter` |
| PluginsResource.getFileBytes | `GET /plugins/{pluginId}/contents/{path}` | none (reached only by other SDK methods or helpers) |
| RecipesResource.setPayload | `PUT /projects/{projectKey}/recipes/{recipeName}` | none (reached only by other SDK methods or helpers) |
| ScenariosResource.runAndWait | `POST /projects/{projectKey}/scenarios/{scenarioId}/run`; `GET /projects/{projectKey}/scenarios/{scenarioId}/get-run-for-trigger/{?triggerId}{?triggerRunId}`; `GET /projects/{projectKey}/scenarios/trigger/{scenarioId}/{triggerId}{?triggerRunId}` | none (reached only by other SDK methods or helpers) |
| SqlResource.finishStreaming | `GET /sql/queries/{queryId}/finish-streaming` | SqlResource.query → `dss sql query` |
| SqlResource.startQuery | `POST /sql/queries/` | SqlResource.query → `dss sql query` |
| SqlResource.streamResults | `GET /sql/queries/{queryId}/stream{?format}{?formatParams}` | SqlResource.query → `dss sql query` |

## Endpoints used by the SDK that are not on the REST page

Driving every public SDK method against a fake transport observed **114 `/public/api` routes** and **31 `/dip/publicapi` routes** with no matching row on the official page (api-deployer, apps, business apps, messaging channels, project-git, code-env logs and usages, and others). The list is in the JSON under `sourceOnlyEndpoints`; it is a lower bound (methods whose requests need a valid body cannot be driven by the generic probe). The `/dip/publicapi` routes (project-git) are outside the documented `/public/api` contract.

---

*Endpoint rows generated 2026-12-11 from the official DSS 15 REST page plus this repository working tree; CLI catalogue totals are test-checked against `buildCommandRegistry()`. JSON `meta` records the source of every number.*
