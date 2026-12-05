# Quaero

[![CI](https://github.com/matteocavo/Quaero/actions/workflows/pipeline_ci.yml/badge.svg)](https://github.com/matteocavo/Quaero/actions/workflows/pipeline_ci.yml)
[![Release](https://img.shields.io/github/v/release/matteocavo/Quaero)](https://github.com/matteocavo/Quaero/releases/latest)
[![MIT License](https://img.shields.io/badge/license-MIT-green)](./LICENSE)

Quaero is a question-driven analytics pipeline that converts raw datasets
into clean analytical marts, semantic metrics, and dashboard-ready outputs.

**[Try the browser-only demo](https://matteocavo.github.io/Quaero/)** ·
[First run walkthrough](WALKTHROUGH.md) · [Run locally](frontend/README.md) · [Reproduce the sample pipeline](REPRODUCIBILITY.md) ·
[Architecture](ARCHITECTURE.md)

Article: [Audit trails for small pandas pipelines: quality scores, column lineage and metric names](https://dev.to/matteocavo/audit-trails-for-small-pandas-pipelines-quality-scores-column-lineage-and-metric-names-2cg6) (DEV, November 2026).

The public demo uses bundled illustrative data and browser CSV analysis. Running
the Python pipeline, persistent projects and Parquet/SQL exports requires Local
Operations on your own machine; the public demo does not run a remote backend.

<img src="https://matteocavo.github.io/images/quaero.png" alt="Quaero interface preview">
<img src="https://matteocavo.github.io/images/quaero_info.png" alt="Quaero project overview">

## Why Quaero Exists

Most analytics tools treat data quality as a solved problem. It rarely is.

Real-world datasets arrive as messy exports with inconsistent schemas,
undocumented columns, and manual cleaning steps that are invisible once applied.
Quaero makes that messy phase explicit, structured, and traceable — from raw
source to mart table, every transformation is logged and every column is scored.

Dataset → Question → Analytical Marts → Dashboard

## What's new in v0.9.0

v0.9.0 - *Human Review* - adds an auditable review workflow to Local Operations. The public GitHub Pages
demo is unchanged: 100% browser-only, with no Human Review and no `/review/*` requests. See
[CHANGELOG.md](CHANGELOG.md) and [api/README.md](api/README.md).

- **Human Review** (Local Operations only): rules R1 (high-impact anomaly) and R3 (data-quality outlier flag)
  produce review items through an explicit sync; a reviewer accepts, corrects or rejects each item. Events are
  append-only and the original value is never overwritten
- **Provenance and integrity**: runs and artifacts carry SHA-256 fingerprints; `snapshot_verified` and
  `artifact_provenance_verified` are reported separately, and unverified items cannot be decided
- **Requirements**: no new dependencies. Same Python and Node versions as v0.8.0; Windows launcher
  `Start-Quaero.bat` / `scripts/start-local.ps1`
- **Database compatibility**: SQLite schema v3, migrated automatically from v1 or v2 on first start. The
  migration is one-way: back up `quaero.db` before upgrading if you may return to v0.8.0
- **Known limitations**: the reviewer name is declared, not authenticated; R2 and R4 are disabled; runs made
  before v0.9.0 cannot be reviewed (no backfill); after a CORRECTED item is ACCEPTED or REJECTED the correction
  overlay no longer applies (history is kept)

## What's new in v0.8.0

v0.8.0 - *Local Operations & Web App* - completes the local React + FastAPI + Python pipeline
application while keeping the public GitHub Pages demo 100% browser-only. See [CHANGELOG.md](CHANGELOG.md),
[frontend/README.md](frontend/README.md) and [api/README.md](api/README.md).

- **End-to-end Local Operations workflow** (`Import → Configure → Run → Results`): upload a local CSV
  to FastAPI (`POST /uploads`), create a config-backed project (`POST /projects`), configure an
  analytical question and optional metric/dimension overrides, launch the real Python pipeline
  (`POST /projects/{project}/run`), monitor run status, explore Parquet marts, inspect Data Quality and
  Anomaly Framing v2, view column-level lineage, and download JSON/CSV results
- **Secure local CSV storage** (`api/services/uploads.py`): strict RFC 4180 content validation,
  configurable byte limits (`QUAERO_MAX_UPLOAD_BYTES`, default 10 MiB), random `upload_<12hex>` IDs, and
  storage inside an untracked `<project_root>/uploads/` folder (never publicly served)
- **One-command Windows launcher** (`scripts/start-local.ps1`): starts FastAPI and the React dev proxy on
  `127.0.0.1` only with ephemeral session-key generation and automatic process cleanup
- **Public Demo & Browser Workspace**: zero-backend interactive mode for GitHub Pages with in-browser
  CSV profiling, filtering, group-by query builder, charts, and exports
- **Data lifecycle management**: uploads are temporary until a project uses them; a Local Storage screen and
  cleanup policies (ask on exit, auto cleanup, keep files) delete only after confirmation
- **Suggested analyses**: deterministic in-browser rules propose measures, groupings and analyses with the reason
  and the limits
- **Transparent question interpretation**: Quaero shows how it reads a question before running it and refuses what
  the pipeline cannot answer instead of answering something else
- **Correct aggregation selection**: `average`, `sum` or `count`, chosen explicitly or read from the question
- **Windows run polling reliability**: run status polling no longer fails intermittently
- **Dark / Light / System themes**: Dark by default, choice remembered only when made explicitly

## What's new in v0.6.0

v0.6.0 - *Operations Console* - adds a local Streamlit console for operating Quaero through the
API. See [CHANGELOG.md](CHANGELOG.md) and [console/README.md](console/README.md).

- **Operations console** (`console/`): project explorer, pipeline operations with run history,
  mart explorer, data quality and anomalies, and a lineage viewer drawn from `lineage.json`;
  it is a client of the API only and `app/ui.py` is unchanged
- **API read endpoints**: `GET /projects/{project}/overview`, `/data-quality`, `/anomalies`,
  `/lineage`, behind the existing API key
- **Licensing notices**: [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) documents the terms of the
  public datasets, runtime-loaded scripts and dependencies; Quaero stays MIT

## What's new in v0.5.0

v0.5.0 - *API & Persistence Foundation* - puts an HTTP interface and a durable run
history on top of the unchanged pipeline. See [CHANGELOG.md](CHANGELOG.md) and
[api/README.md](api/README.md).

- **FastAPI layer** (`api/`): browse projects, summaries and paginated mart previews,
  trigger async runs and poll their status; API-key authentication (fail-closed),
  path-traversal and SSRF protection
- **SQLite persistence** (`db/store.py`): project registry, run lifecycle and mart
  registry with atomic state transitions; run history via
  `GET /projects/{project}/runs`; no new dependency

Run the API locally with:

```bash
export QUAERO_API_KEY="your-secret-key"
uvicorn api.main:app --host 127.0.0.1 --port 8000
```

## What's new in v0.4.0

v0.4.0 closes two gaps left from the original roadmap: making the lineage
graph actually *visible*, and making anomaly reports *actionable*.

**Lineage HTML export**
- `pipelines/lineage_html.py`: reads `metadata/lineage.json` and generates
  a self-contained `metadata/lineage.html` — a Mermaid.js flowchart
  grouped by layer (RAW → STAGING → MART) with colour-coded edges
  (passthrough, normalized, type_cast, aggregated); zero build step required

**Anomaly Framing v2**
- `pipelines/anomaly_framing.py`: enriches the existing anomaly report with
  `frequency` (fraction of flagged rows), `impact` (low / medium / high),
  `suggested_action` (deterministic guidance by impact × detection method),
  and a top-level `business_summary`; written to
  `metadata/anomaly_report_v2_<source>.json` — backward-compatible with v1

## What's new in v0.3

v0.3 introduces three major additions built around a single principle: the
data preparation phase should be transparent, not hidden.

**Milestone 1 — Cleaning Review**
- `pipelines/dq_scorer.py`: per-column Data Quality score (completeness,
  uniqueness, outlier flag, format consistency) written to
  `metadata/dq_score_<source>.json` after every run
- `pipelines/cleaning.py`: every transformation now emits a structured entry
  in `metadata/cleaning_log_<source>.json` — step name, affected columns,
  rows impacted, and a human-readable rationale

**Milestone 2 — SQL + BI Integration**
- `pipelines/sql_export.py`: generates PostgreSQL-ready DDL + INSERT statements
  for each mart, written to `marts/<mart_name>.sql`
- `pipelines/pbi_export.py`: generates `metadata/pbi_schema.json` with
  Power BI-compatible column types, suggested table relationships, and starter
  DAX measures for every numeric column

**Milestone 3 — Semantic Layer + Lineage**
- `pipelines/lineage.py`: builds a column-level lineage graph (`raw → staging
  → mart`) with typed edges (passthrough, normalized, type_cast, aggregated),
  written to `metadata/lineage.json`
- `kpi_engine/metrics_yaml.py`: generates dbt-style metric definitions in
  `metrics/metrics.yml` — name, label, description, aggregation type, and
  source column for every numeric mart metric

## Pipeline overview

```text
                +------------------+
Dataset ───────▶| Ingestion        |
                +------------------+
                         │
                         ▼
                +------------------+
                | DQ Profiling     |◀── dq_score_<source>.json  [NEW]
                +------------------+
                         │
                         ▼
                +------------------+
                | Cleaning         |◀── cleaning_log_<source>.json  [NEW]
                +------------------+
                         │
                         ▼
                +------------------+
Question ──────▶| Semantic Engine  |
                +------------------+
                         │
                         ▼
                +------------------+
                | Mart Builder     |◀── marts/<name>.sql  [NEW]
                +------------------+
                         │
                         ▼
                +------------------+
                | Output Layer     |◀── pbi_schema.json · lineage.json · metrics.yml  [NEW]
                +------------------+
                         │
                         ▼
                Dashboard-ready outputs (Parquet + SQL + PBI schema)
```

↑ Data Lineage Tracker traces every column from raw through staging to mart.

Steps performed automatically:

- dataset profiling and per-column DQ scoring
- data cleaning and normalization with structured decision log
- semantic inference of metrics and dimensions
- optional LLM-assisted inference fallback for ambiguous questions
- mart table generation
- PostgreSQL DDL + INSERT export for each mart
- Power BI schema with suggested relationships and DAX measures
- column-level data lineage graph
- dbt-style YAML metric definitions
- analytics metadata creation
- anomaly detection
- dashboard suggestions

## Project-scoped artifacts

Pipeline outputs are isolated per project so runs from different datasets do not
mix snapshots, marts, or metadata in shared folders. If an artifact depends on
a dataset, mart, metric column, business question, or pipeline run, it is
stored under `projects/<normalized_source_name>/`.

Canonical structure:

```text
projects/
  <project_name>/
    raw/
    staging/
    integrated/  # optional, only for projects that combine multiple datasets
    marts/
    metadata/
    README.md
```

Project-specific files include raw snapshots, staging outputs, optional integrated datasets, mart tables, profiling output, run manifests, anomaly reports, analytics metadata, dashboard suggestions, semantic metadata, generated project documentation, and `final_summary_report.json`.

Within each project, `marts/` stores analytical tables used by the pipeline and can be loaded directly into BI tools such as Power BI, Tableau, and Looker Studio. Each generated project `README.md` also includes automatic profiling-driven sections for dataset overview, dataset description, metric interpretation, analysis results, generated artifacts, and project-specific coverage information. Project README titles are automatically humanized from the project identifier, for example `global_economic_indicators` becomes `Global Economic Indicators Analysis`.

## Semantic metric naming

Quaero applies a framework-wide semantic naming rule to generated metric
columns so outputs remain self-descriptive across datasets.

Rules:

- avoid generic metric names such as `metric_value`, `value`, or `measure`
- use `<aggregation>_<source_metric_column>` when a physical source metric
  exists, for example `avg_trip_distance`, `total_fare_amount`, or
  `avg_streams`
- use `record_count` for row-count metrics
This rule applies across analytical marts and summary outputs.

## Setup

Repository note:

- the repository root folder should also use the project name `Quaero`
  when possible

1. Create a Python 3.11+ virtual environment.
2. Install dependencies:

```bash
pip install -r requirements.txt
pip install pytest ruff
```

## Supported input formats

The CLI in `app/main.py` supports:

- local CSV files
- local Parquet files
- direct CSV URLs
- direct Parquet URLs

The current outputs are BI-tool agnostic in positioning and can feed multiple dashboard tools, including Power BI, Tableau, and Looker Studio, by loading the generated marts directly.

## Python module and UI usage

Quaero can now be used in three ways:

- from the CLI for direct and config-driven runs
- as an importable Python module for app integrations
- through the local Streamlit UI in `app/ui.py`

The module-friendly helpers exposed by `app/main.py` are:

```python
from app.main import run_pipeline, run_project_pipeline

result = run_pipeline(
    dataset_path="sample_data/release_impact_sample.csv",
    source_name="release_impact",
    question="Which release years generate the strongest average streams?",
    project_root=".",
)

project_result = run_project_pipeline(
    config_path="projects/global_economic_indicators/project_config.json",
    project_root=".",
)
```

These helpers return the full pipeline result dictionary, which makes them
suitable for Streamlit or other lightweight application layers.

## Question-driven analysis

The preferred workflow is now question-driven. In the common case, you only
need:

- a dataset input
- a business question
- a source name
- a project root

Use the CLI to run the pipeline on a local file or direct URL:

```bash
python -m app.main sample_data/release_impact_sample.csv \
  --source-name "release_impact" \
  --question "Which release years generate the strongest average streams?" \
  --project-root .
```

PowerShell example on one line:

```powershell
python -m app.main sample_data/release_impact_sample.csv --source-name "release_impact" --question "Which release years generate the strongest average streams?" --project-root .
```

`--metric-column` and `--dimension-column` are now optional overrides. The pipeline uses
deterministic semantic inference to resolve:

- the metric column from numeric fields and metric-related question terms
- the dimension column from grouping-friendly categorical, temporal, or
  strongly hinted ID/location fields
- the aggregation intent from keywords such as `average`, `total`, `count`,
  `highest`, or `lowest`

Use `--metric-column` or `--dimension-column` only as manual overrides when the
question is too ambiguous for automatic inference.

### How a question is read (and when it is refused)

For a single dataset, Quaero reads the question with deterministic keyword rules in English and Italian
(`kpi_engine/question_interpreter.py`) and never answers a different question than the one asked:

- **Read as asked:** "total / sum" is the sum, "average" the average, "how many" a count, and "most revenue" or
  "most streams" is the *total* of that numeric column (not a row count). Highest/lowest sets the order.
- **Your choices win:** a metric, dimension, aggregation or time column you choose explicitly (`--metric-column` and
  `--dimension-column`, the API fields, the wizard selectors) always overrides the wording; the aggregation
  (`average`, `sum`, `count`) is an API and wizard choice.
- **Shown before it runs:** the Local Operations wizard and `POST /uploads/{upload_id}/interpretation` show the
  measure, grouping, aggregation, order, time column and filters, and whether each was chosen by you, read from the
  question or assumed.
- **Refused, with the reason:** median, minimum/maximum, percentage and ratio, grouping by month or year when the
  data has no such column, period or value filters ("in 2023", "only North"), comparing two values, two measures at
  once, why/causal questions and forecasts. They are never turned into a different calculation. Vague questions
  ("What patterns are there?") ask for a measure and a grouping instead of picking columns by chance.
- Identifier, constant and entirely empty columns are not used as a measure unless you choose them.

Available aggregations: `average`, `sum`, `count` over one measure and one grouping. The optional LLM fallback below
applies only to the multi-dataset path; it is not used for single-dataset questions.

When deterministic inference cannot confidently resolve a metric or dimension,
Quaero can optionally use an LLM fallback. This path is disabled by default and
is only activated when `QUAERO_ANTHROPIC_API_KEY` is present in the environment.
If the fallback succeeds, the selection mode is recorded as `llm_assisted`;
otherwise Quaero keeps the existing deterministic error behavior and asks for a
manual override.

Manual override example:

```bash
python -m app.main sample_data/release_impact_sample.csv \
  --source-name "release_impact" \
  --question "Which release years generate the strongest average streams?" \
  --metric-column streams \
  --dimension-column release_year \
  --project-root .
```

Local Parquet example:

```bash
python -m app.main projects/nyc_taxi/raw/yellow_tripdata_2024-01.parquet \
  --source-name nyc_taxi \
  --question "Which pickup locations generate the highest average trip distance?" \
  --project-root .
```

Direct URL CSV example:

```bash
python -m app.main "https://datahub.io/core/s-and-p-500-companies/r/0.csv" \
  --source-name sp500 \
  --question "Which sectors contain the highest number of companies?" \
  --project-root .
```

Direct URL Parquet example:

```bash
python -m app.main "https://example.com/data/yellow_tripdata_2024-01.parquet" \
  --source-name nyc_taxi \
  --question "Which pickup locations generate the highest average trip distance?" \
  --project-root .
```

The CLI automatically normalizes the source name and creates the project folder
at `projects/<normalized_source_name>/` before running any pipeline modules.

## Config-driven projects

The framework also supports config-driven project execution for one-dataset and
multi-dataset projects:

```bash
python -m app.main --config projects/<project_name>/project_config.json --project-root .
```

Config mode still remains question-driven. Each project-level `project_config.json` must
include a top-level `question`, and that question is propagated into:

- `projects/<project_name>/metadata/final_summary_report.json`
- the generated project `README.md`
- `projects/<project_name>/metadata/dashboard_suggestions_<project>.json`

The project question guides the primary analytical narrative by influencing:

- the selected primary mart in the summary and README
- the explanation text in the generated README
- the lead metric and primary mart recorded in dashboard suggestions

Generic marts are still preserved. The question affects emphasis and narrative,
not whether the framework generates its standard outputs.

Example config:

```json
{
  "project": "global_economic_indicators",
  "question": "How do global GDP, inflation, and unemployment evolve over time and how are they related?",
  "datasets": [
    {
      "name": "gdp",
      "url": "https://raw.githubusercontent.com/datasets/gdp/master/data/gdp.csv",
      "time_column": "year"
    },
    {
      "name": "inflation",
      "url": "https://api.worldbank.org/v2/country/all/indicator/FP.CPI.TOTL.ZG?format=json&per_page=20000",
      "time_column": "year"
    }
  ]
}
```

For the public repository, `global_economic_indicators` is the single
maintained config-driven demo project kept alongside the framework. Additional
real-world projects are intended to live in separate repositories and link back
to Quaero as the underlying engine.

## Demo outputs

After a successful run, the pipeline produces outputs such as:

- raw snapshot under `projects/release_impact/raw/`
- cleaned staging data under `projects/release_impact/staging/`
- analytical marts under `projects/release_impact/marts/`
- metadata outputs under `projects/release_impact/metadata/`
- final summary report at
  `projects/release_impact/metadata/final_summary_report.json`

The `marts/` directory stores the analytical tables used for answering the
question and supporting diagnostics. These marts are dashboard-ready and can be
loaded directly into Power BI, Tableau, Looker Studio, and other BI tools that
support Parquet files. As of v0.3 each mart is also exported as a `.sql` file.

Full list of metadata outputs per project run:

| File | Description |
|------|-------------|
| `metadata/<source>_profile.json` | Column-level dataset profile |
| `metadata/cleaning_summary_<source>.json` | Cleaning stats summary |
| `metadata/cleaning_log_<source>.json` | **[v0.3]** Structured log of every transformation decision |
| `metadata/dq_score_<source>.json` | **[v0.3]** Per-column Data Quality score (0–100) |
| `metadata/pbi_schema.json` | **[v0.3]** Power BI schema with types, relationships, DAX measures |
| `metadata/lineage.json` | **[v0.3]** Column-level lineage graph (raw → staging → mart) |
| `metadata/analytics_metadata_<source>.json` | Analytical metadata |
| `metadata/anomaly_report_<source>.json` | Anomaly detection report |
| `metadata/dashboard_suggestions_<source>.json` | Dashboard layout suggestions |
| `metadata/metrics_definitions.json` | Metric definitions (JSON) |
| `metrics/metrics.yml` | **[v0.3]** dbt-style YAML metric definitions |
| `marts/<mart_name>.parquet` | Analytical mart (Parquet) |
| `marts/<mart_name>.sql` | **[v0.3]** PostgreSQL DDL + INSERT export |
| `metadata/lineage.html` | **[v0.4]** Mermaid.js lineage flowchart (RAW → STAGING → MART) |
| `metadata/anomaly_report_v2_<source>.json` | **[v0.4]** Enriched anomaly report with impact, frequency, suggested action |
| `metadata/final_summary_report.json` | Full pipeline run summary |

For config-driven projects, `final_summary_report.json` also records:

- the project question
- the selected primary mart and primary KPI
- per-dataset coverage with `min_year` and `max_year`

This coverage metadata helps BI authors understand why an integrated dataset
may contain later years for some metrics and nulls for others without
inspecting raw Parquet files directly.

## Demo dataset

A small runnable sample dataset is included at:

`sample_data/release_impact_sample.csv`

It is synthetic demonstration data created for Quaero and distributed under the MIT License; the
`projects/release_impact/` demo project was generated from it.

For a config-driven example built on public data, see
`projects/global_economic_indicators/project_config.json`. Those datasets are downloaded when the
project is run and keep their providers' terms (see
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)).

`sample_data/` should contain only tiny demo files or lightweight
documentation. Large real datasets should not be committed to the repository.

## Using external datasets

Use large local or downloaded datasets by pointing the CLI at a local path or a
direct file URL without committing the data to GitHub.

Recommended guidance:

- keep large real datasets outside the repository when possible
- use `sample_data/` only for tiny demo assets or documentation
- store download links and local setup instructions in docs instead of checking
  the data into git
- run larger datasets from a local path or project-specific raw folder such as
  `projects/<project_name>/raw/`

This keeps the repository lightweight while still making it easy to test the
pipeline with realistic external data. External datasets remain subject to their
providers' terms; check them before redistributing any data or outputs derived from them
(see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)).

## Streamlit UI

Quaero includes a lightweight local UI at `app/ui.py`.

Run it with:

```bash
streamlit run app/ui.py
```

The UI is a thin layer over the same module helpers used by the CLI. It now supports:

- single-dataset runs from an uploaded CSV/Parquet file
- single-dataset runs from a direct dataset URL
- multi-dataset project runs built in the UI with one source per dataset
- uploaded files or fetch URLs for each dataset in a config-driven project

For multi-dataset runs, the UI writes a stable `project_config.json` under the
project folder and reuses the standard config-driven pipeline path, so the UI is
now aligned with Quaero's actual multi-dataset architecture instead of exposing
only the single-dataset path.

## Operations console

`console/` is a local Streamlit console for operating Quaero through the API: explore projects,
start runs and follow their status and history, browse marts, inspect data quality, anomalies and
lineage. It is a thin client of the FastAPI (it never reads artifacts or the database directly) and is
separate from the pipeline UI in `app/ui.py`, which is unchanged.

```bash
export QUAERO_API_KEY="your-secret-key"
uvicorn api.main:app --host 127.0.0.1 --port 8000      # terminal 1
streamlit run console/app.py                           # terminal 2 (same QUAERO_API_KEY)
```

See [console/README.md](console/README.md) for the screens, configuration and limitations.

## Web app (Public Demo & Local Operations)

`frontend/` is a React 19 + TypeScript web app (Vite) with two distinct operating modes:

| Feature | Public Demo (Default) | Local Operations |
|---|---|---|
| **Backend required** | No (100% browser-only) | Yes (local FastAPI + Python pipeline + SQLite) |
| **Network activity** | Zero `/api` requests | Loopback (`127.0.0.1`) same-origin proxy only |
| **CSV analysis** | In-browser profiler & Browser Workspace (`tab memory only`) | Server upload (`POST /uploads`) → Project creation (`POST /projects`) → Real Python pipeline (`POST /projects/{project}/run`) |
| **Generated outputs** | In-browser charts & CSV/JSON table exports | Parquet & SQL marts, Data Quality (`dq_score`), Anomaly Framing v2, Lineage DAG (`lineage.json`), Power BI schema, `metrics.yml` |
| **Persistence** | None (cleared on page reload) | `<repo_root>/uploads/`, `projects/<project>/`, `runs/`, `quaero.db` |

### Local installation & how to launch Quaero (Windows)

```powershell
# 1. Install Python & frontend dependencies (once)
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt
npm --prefix frontend ci

# 2. Launch FastAPI (127.0.0.1:8000) + React dev proxy (127.0.0.1:3000) in one command
.\scripts\start-local.ps1
# (or: npm --prefix frontend run start:local)
```

`.\scripts\start-local.ps1` binds both servers strictly to `127.0.0.1` (never LAN), generates an ephemeral 256-bit `QUAERO_API_KEY` for the session if none is set in your environment, verifies `/health` and proxy readiness, and terminates both processes cleanly on `Ctrl+C`.

You can also start the two servers manually in separate terminals:

```bash
export QUAERO_API_KEY="your-secret-key"
uvicorn api.main:app --host 127.0.0.1 --port 8000     # terminal 1
cd frontend && npm ci && npm run dev                  # terminal 2 -> http://127.0.0.1:3000
```

Once `http://127.0.0.1:3000` opens, click the mode button in the top header, select **Local Operations**, and open **Import & Profile Data** (or **Pipeline Operations**) to run the `Import → Configure → Run → Results` workflow.

### Local Storage: temporary uploads, saved projects and cleanup

In Local Operations mode the **Local Storage** screen shows the space used by temporary uploads, uploads that a
project keeps, project settings and generated files. Uploads are **temporary** until a project uses them; an
upload used by a project is never deleted by the cleanup. Choose what happens when Quaero closes: **Ask on exit**
(default), **Auto cleanup** (this session's temporary uploads only) or **Keep files**. After a crash the
leftovers of the earlier session are listed, never deleted automatically. Every permanent deletion asks for
explicit confirmation and lists exactly what will go. Details and rules: `api/README.md`.

### Where uploaded files are stored & how to remove local project data

- **Uploaded CSV files**: stored in `<repo_root>/uploads/upload_<12hex>.csv` with schema metadata in `<repo_root>/uploads/upload_<12hex>.json`. The original filename is never used as a filesystem path, and `uploads/` is untracked (`.gitignore`) and never publicly served.
- **Created local projects**: stored in `<repo_root>/projects/<project_name>/` (`project_config.json`, `raw/`, `staging/`, `marts/`, `metadata/`, `metrics/`).
- **Run state & SQLite registry**: stored in `<repo_root>/runs/` and `<repo_root>/quaero.db`.

To remove a local project and its uploaded dataset:

```powershell
Remove-Item -Recurse -Force .\projects\<project_name>
Remove-Item -Force .\uploads\<upload_id>.*
# Optional: reset all local run manifests and SQLite state
Remove-Item -Recurse -Force .\runs
Remove-Item -Force .\quaero.db*
```

### Security limitations

- **Single-user loopback design**: Local Operations is designed for a single user on `127.0.0.1`. The Vite dev/preview proxy attaches `QUAERO_API_KEY` from the server environment to allowlisted `/api/*` requests so the key never enters browser code, which means the dev server itself must never be bound to `0.0.0.0` or exposed on an untrusted network.
- **Manual data retention**: Uploaded CSVs in `uploads/` and generated project artifacts in `projects/` remain on disk until you delete them; there is no automatic TTL cleanup or multi-tenant quota enforcement.

See [frontend/README.md](frontend/README.md) and [api/README.md](api/README.md) for full details on modes, proxy policy, tests and the GitHub Pages setup.

## Testing

Run the automated tests with:

```bash
pytest tests
```

CI also runs the formatting, lint and byte-compile checks:

```bash
ruff format --check .
ruff check .
python -m compileall app api db console pipelines kpi_engine tests
```

## License

Quaero is open source software released under the MIT License.

Copyright (c) 2026 Matteo Cavo. See [LICENSE](LICENSE).

Third-party libraries and external datasets remain subject to their respective upstream terms.
See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

If Quaero helps make your data preparation more traceable, consider starring the repository.
