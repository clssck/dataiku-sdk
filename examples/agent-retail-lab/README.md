# Agent Retail Lab

A complete Dataiku DSS example project, deployable to a fresh DSS trial with the `dss` CLI.
It is a synthetic retail analytics lab that exercises most of what the CLI can inspect and change.

## What the lab contains

- **Flow:** 67 recipes in 9 flow zones (raw inputs, enrichment, transaction marts, customer
  analytics, reporting, demand model development and evaluation, interoperability lab, recipe
  coverage). They include prepare, join, fuzzy join, group, window, pivot, split, sort, top N,
  distinct, stack, sync and sampling recipes plus Python (one uses Polars), R and shell
  recipes. 72 managed datasets and one managed folder of published reports.
- **Inputs:** 20 uploaded datasets: orders, customers, products, a retail panel history, and
  format fixtures (CSV, TSV, gzip, fixed width, JSON, JSONL, XML, Avro, Excel).
- **Machine learning:** two visual ML training recipes (ridge and gradient boosted trees) with
  scoring and evaluation recipes, a model evaluation store, model comparisons and a visual
  analysis.
- **Scenarios:** `sci_ml_refresh` (retrain, score and gate the demand models),
  `py_customer_quality_gate` (customer metrics quality gate) and `retail_reporting_refresh`
  (reporting build and connections audit macro). All are manual (no active triggers).
- **Data quality:** rules on 19 datasets.
- **Documentation and collaboration:** wiki with attachments, dashboards and insights,
  statistics worksheets, Jupyter notebooks, discussions, tags, project variables and a
  project library. The project is also a Dataiku app template.

## Prerequisites

- A fresh DSS trial (DSS 15) with the `dataiku-managed-storage` connection, which trials
  provide. Your user needs to be able to create projects and code environments.
- Bun 1.5.0 or later and the `dss` CLI on `PATH`, configured for the trial
  (`npm install --global dataiku-sdk`, then `dss auth login` or `DATAIKU_URL` and
  `DATAIKU_API_KEY`).
  Check the connection with `dss doctor`.

## Deploy

From the repository root:

```sh
bun examples/agent-retail-lab/deploy.ts
```

Options:

- `--project-key KEY`: import under another key (default `AGENT_RETAIL_LAB`). The key must
  not exist yet.
- `--plan`: run the read-only checks and print every write step without changing DSS.

The script checks the archive and the managed connection, creates the `agent_retail_polars`
Python code env with Polars if it is missing (or reuses it), imports the project, builds every
managed dataset and folder, trains the two saved models, runs the three scenarios, computes
data quality, and verifies the result with `dss project doctor`, the saved model versions and
a row check on every managed dataset. It stops with a non-zero exit code at the first failure.
A full deploy took about 7 minutes on a DSS 15 trial; creating the code env adds a few
minutes, and slow Kubernetes compute can add more.

To remove the project, first delete every file in the managed folder, then the project.
`--drop-data` clears managed datasets but not managed folders; files left in the folder stay
in storage and reappear in the folder of the next import under the same key.

```sh
dss folder contents 8CKJUU9V --project-key AGENT_RETAIL_LAB
dss folder delete-file 8CKJUU9V /retail-operating-brief.html --project-key AGENT_RETAIL_LAB
dss folder delete-file 8CKJUU9V /retail-dashboard.pdf --project-key AGENT_RETAIL_LAB
dss folder delete-file 8CKJUU9V /demand-model-review.pdf --project-key AGENT_RETAIL_LAB
dss folder delete-file 8CKJUU9V /retail-flow-catalog.docx --project-key AGENT_RETAIL_LAB
dss project delete AGENT_RETAIL_LAB --drop-data
```

Delete any other path `folder contents` lists the same way.

## Not included

- **Trained models:** the archive has no saved model versions, analysis sessions or managed
  data. The deploy rebuilds the Flow and retrains the models, so metrics can differ slightly
  from the original run.
- **Labeling annotations:** the two labeling tasks are imported without annotations.
- **Dataiku app instances:** the project is an app template; no app instance is included.
- **Parquet inputs** are stored as canonical CSV uploads.
- **History:** timelines, version history authors and other identity metadata were removed;
  objects carry the placeholder author `lab_author`.
