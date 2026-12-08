# Coding Agent Execution Brief — TechPulse Analytics

This file is the authoritative implementation specification and coding-agent brief for the `techpulse-analytics` repository.

It combines the original assignment-derived requirements with the finalized engineering decisions for this portfolio project.

The document distinguishes between:

- **Assignment requirements:** Requirements originating from the original assignment.
- **Engineering decisions:** Additional implementation choices made for this project.
- **Open assumptions:** Decisions that must be validated against the actual source data or clarified before implementation.

The complete project requirements are documented in **Appendix A**. Do not omit, weaken, or reinterpret any mandatory assignment requirement.

When a requirement in this brief is more specific than the original assignment, follow it as the finalized project decision unless it is explicitly identified as an open assumption.

---

## 1. Mission and finalized project decisions

Create a complete, runnable and testable Data Engineering portfolio project named **TechPulse Analytics** in the GitHub repository **`techpulse-analytics`**.

### 1.1 Project objective

Build an end-to-end batch data pipeline that ingests technology-news articles and company metadata, cleans and standardizes the data, enriches articles with company information, models article-reported ARR observations over time, and produces query-ready analytical datasets.

The project should demonstrate practical Data Engineering skills, including data ingestion, transformation, data modelling, quality validation, lineage, testing, reproducibility and documentation.

### 1.2 Selected engineering approach

The following are finalized engineering decisions for this portfolio implementation:

- **Processing:** PySpark.
- **Execution target:** Databricks Free Edition.
- **Architecture:** Lightweight Bronze → Silver → Gold Medallion batch pipeline.
- **Source files:** `tech_news.csv` and `company_metadata.json`.
- **Version control:** GitHub.
- **Repository:** `techpulse-analytics`.
- **Primary coding agent:** Codex.
- **Local testability:** Keep transformation logic testable outside Databricks wherever practical.
- **Output format:** CSV files for all mandatory Gold datasets.
- **Database:** No mandatory database. DuckDB is optional.

**Important distinction:** The original assignment permits local Python/Pandas or PySpark. Choosing PySpark, Databricks and Medallion architecture is our engineering approach for this portfolio project, not a claim that the original assignment mandates those technologies.

### 1.3 Required output and modeled-table add-ons

The single final assignment deliverable in `data/output/` is:

- `ai_articles_enriched.csv`

The original assignment also asks for one CSV per modeled warehouse table. Keep these three modeled-table add-ons separate from the final deliverable under `data/processing/gold/`:

- `dim_company.csv`
- `articles_enriched.csv`
- `fact_arr_observation.csv`

Optional audit reports may be generated when useful:

- `data/quality/reports/data_quality_issues.csv`
- `data/quality/reports/unmatched_companies.csv`

These reports are optional, must not be placed in `data/output/`, and remain separate from the modeled-table CSV add-ons.

### 1.4 Scope and exclusions

- Keep the implementation compact, modular, testable, auditable and easy to explain in a 60-minute technical review.
- Do not introduce unnecessary infrastructure.
- Do not require Delta Lake, DLT/Lakeflow, streaming, Airflow, APIs, dashboards, Terraform, Kubernetes, paid cloud services or a mandatory database.
- DuckDB and semantic search are optional bonuses only. Complete and test all mandatory pipeline requirements before attempting them.
- The supplied company metadata is authoritative for this exercise. Never silently substitute real-world company facts.
- Treat each valid source `revenue` as an article-reported ARR observation as of that article's `published_date`.
- The normalized measure is `arr_usd`.
- Retain raw values and source lineage. Never represent article-reported ARR as verified company master data.
- Make input, final-output, optional quality-report and log paths configurable.
- Do not hardcode personal workspace paths or assume a local repository path is directly available to Databricks serverless compute.
- Do not assume the repository already contains any project files.

---

## 2. Required compact repository structure

Create every mandatory file below with meaningful, working content. Do not create empty placeholders.

Small adjustments are acceptable only when they improve cohesion and do not obscure the layer boundaries or omit a requested deliverable.

```text
techpulse-analytics/
├── data/
│   ├── input/                    # Original CSV and JSON inputs
│   ├── processing/
│   │   ├── bronze/               # Persisted source-faithful CSV checkpoints
│   │   ├── silver/               # Persisted cleaned/enriched CSV checkpoint
│   │   └── gold/                 # Modeled table CSV add-ons
│   ├── quality/
│   │   ├── logs/                 # Pipeline and validation logs
│   │   └── reports/              # Optional quality reports
│   └── output/                   # ai_articles_enriched.csv only
├── notebooks/
│   └── techpulse_pipeline.py     # Databricks-compatible execution entry point
├── src/
│   └── techpulse/
│       ├── __init__.py
│       ├── main.py
│       ├── config.py
│       ├── bronze/
│       │   ├── __init__.py
│       │   └── ingestion.py
│       ├── silver/
│       │   ├── __init__.py
│       │   ├── cleaning.py
│       │   ├── enrichment.py
│       │   └── validation.py
│       └── gold/
│           ├── __init__.py
│           ├── models.py
│           └── exports.py
├── tests/
│   ├── conftest.py
│   ├── test_ingestion.py
│   ├── test_cleaning.py
│   ├── test_enrichment.py
│   ├── test_models.py
│   └── test_exports.py
├── requirements.txt
├── README.md
├── ARCHITECTURE.md
├── PROMPT.md
├── AGENTS.md
└── .gitignore
```

The agent may add a small helper module only when justified.

Do not split every individual transformation into its own file. Keep transformation logic in cohesive modules and keep file writing separate from business modelling.

`semantic_search.py` may be added only if the optional semantic-search bonus is actually implemented. It is not part of the mandatory repository structure.

`PROMPT.md` is the authoritative project specification. Do not create a second, competing requirements document containing duplicated project rules.

---

## 3. File-by-file authoring instructions

Create all mandatory files as complete deliverables, not stubs.

1. **`src/techpulse/__init__.py` and layer `__init__.py` files**
   - Make package imports predictable.
   - Export public functions only when useful.

2. **`src/techpulse/config.py`**
   - Centralize configurable input, Bronze, Silver, model-add-on, final-output, quality-report and log paths, source filenames, CSV options, date convention and other small pipeline settings.
   - Support local execution and Databricks paths without embedding personal workspace paths.
   - Prefer simple dataclasses or a similarly lightweight configuration approach.
   - Avoid a complex configuration framework.

3. **`src/techpulse/bronze/ingestion.py`**
   - Read the CSV and JSON with Spark and explicit schemas where practical.
   - Flatten the JSON top-level company-name keys into one row per company.
   - Preserve raw source values, source filename and stable source lineage.
   - Retain all records, including malformed values. Do not filter bad records in Bronze.
   - Validate required source columns and fail with a clear error if they are absent.

4. **`src/techpulse/silver/cleaning.py`**
   - Implement reusable, independently testable revenue/ARR parsing, currency conversion, range midpoint handling, date parsing/calendar attributes and category normalization.
   - Preserve raw inputs and emit explicit statuses/reasons.

5. **`src/techpulse/silver/enrichment.py`**
   - Implement explicit company aliases, conservative optional fuzzy fallback, metadata joins, company age and size categories.
   - Preserve unmatched articles and make match decisions reviewable.

6. **`src/techpulse/silver/validation.py`**
   - Implement required-column, parse-status, duplicate-key, referential-integrity, AI-filter and output-schema checks.
   - Capture actionable quality exceptions and unmatched-company records in audit datasets.

7. **`src/techpulse/gold/models.py`**
   - Build `dim_company`, `articles_enriched`, `fact_arr_observation` and `ai_articles_enriched` with documented grains, keys and stable schemas.
   - Preserve article-specific ARR observations only in the fact/enriched article outputs, not as company master attributes.

8. **`src/techpulse/gold/exports.py`**
   - Export each required Gold dataset to its own clearly named CSV.
   - Handle Spark's directory-based CSV writer explicitly so final deliverable filenames are unambiguous single CSV files where the runtime permits.
   - Include headers, consistent null representation, valid headers for empty datasets and controlled replacement on reruns.
   - Do not append duplicate data.

9. **`src/techpulse/main.py`**
   - Provide one documented pipeline entry point that runs Bronze, Silver, Gold, validations, logging/counts and all mandatory exports in order.
   - Accept configuration/paths and make reruns deterministic.

10. **`notebooks/techpulse_pipeline.py`**
    - Provide a Databricks Free Edition-friendly way to invoke the same pipeline code.
    - Clearly identify whether this file is a Databricks source notebook using supported notebook cell markers or a normal Python launcher invoked from a Databricks notebook.
    - Do not assume that a normal `.py` file automatically behaves as an executable Databricks notebook.
    - Explain how to upload/access source files through a supported location, preferably a Unity Catalog Volume if available.
    - Do not assume local repository paths are mounted or accessible to serverless compute.
    - Use the Spark runtime provided by Databricks. Do not install a conflicting standalone PySpark distribution in the workspace.
    - Mention likely Free Edition serverless package/network restrictions and avoid paid features.

11. **`tests/conftest.py` and all test modules**
    - Supply small deterministic fixtures and focused tests for every required case in Appendix A.
    - Keep tests independent of external network access, model downloads and Databricks notebooks.
    - Use `pytest`.
    - Test transformations and modelling logic independently wherever practical.

12. **`requirements.txt`**
    - List only direct dependencies actually needed for the mandatory local development/test workflow, with compatible versions or sensible bounds.
    - Do not add optional semantic-search, embedding or DuckDB dependencies unless that bonus is implemented.
    - Do not pin a standalone PySpark version for execution inside Databricks.
    - Document the distinction between the local development/test environment and the Spark runtime supplied by Databricks.
    - Where local Spark integration tests are supported, document their Java/Spark prerequisites separately. Do not make Databricks execution dependent on a conflicting local Spark installation.

13. **`README.md`**
    - Write for a reviewer who has cloned the repository and needs to run and assess it.
    - Include project objective, architecture summary, prerequisites, installation, input placement, configuration, local run command, Databricks Free Edition run instructions, regeneration of every required CSV, test command, output descriptions, table grains/relationships, sample usage/queries, assumptions, limitations and optional bonus instructions only if implemented.
    - Clearly state that source datasets may be omitted from public GitHub if sharing terms do not permit publication, and explain how to supply them locally.

14. **`ARCHITECTURE.md`**
    - Document source-to-target flow and each Medallion layer.
    - Include table grains, keys, relationships, ARR observation semantics, source lineage, invalid-record handling, quality/audit strategy, rerun/idempotency, backfills, schema-change behavior, deriving latest/quarterly ARR and a pragmatic path to scheduled production processing without implementing extra infrastructure now.

15. **`PROMPT.md`**
    - This complete specification and coding-agent brief.
    - Preserve Appendix A in full.
    - Do not create competing or contradictory project specifications.

16. **`AGENTS.md`**
    - Give future coding agents concise repository-specific rules:
      - Read `PROMPT.md` first.
      - Preserve requirements and schemas.
      - Inspect before editing.
      - Make focused changes.
      - Run relevant tests.
      - Never claim unexecuted tests or Databricks runs.
      - Keep dependencies/infrastructure minimal.
      - Protect source data/secrets.
      - Update documentation when behavior/schema changes.

17. **`.gitignore`**
    - Ignore virtual environments, Python caches, pytest caches, notebook checkpoints, local secrets/configuration, generated `data/output/` files, optional `data/processing/` intermediates, generated `data/quality/logs/` and `data/quality/reports/` contents, temporary Spark output and local databases if any.
    - Do not ignore source code, tests, README, architecture documentation, PROMPT.md, AGENTS.md, requirements.txt or a deliberately documented safe sample-output directory.

18. **Data folders**
    - Create the complete `data/input/`, `data/processing/bronze/`, `data/processing/silver/`, `data/processing/gold/`, `data/quality/logs/`, `data/quality/reports/` and `data/output/` folder structure.
    - Put supplied original data in the local input folder only when available and permitted.
    - Never modify original source values.
    - Do not commit generated output by default.
    - Synthetic samples must be clearly labelled.

---

## 4. Transformation and modelling invariants

Implement every transformation, schema, validation, evaluation expectation and definition of done in Appendix A.

The following invariants must always hold:

- Revenue values must be parsed into integer USD `arr_usd` using the specified currency rates, range midpoint, scale suffixes and explicit parse statuses.
- Never coerce unknown, missing or invalid revenue values to zero.
- Dates must be parsed deterministically. Preserve raw dates and document the treatment of ambiguous numeric dates.
- Category taxonomy and fallback must be explicit.
- Company alias resolution must not force uncertain matches. Unmatched articles remain present.
- Company age and size boundaries must follow the exact specified rules.
- AI eligibility is article category AI/ML **OR** metadata industry AI/ML. The downstream export additionally applies the inclusive 2022–2024 date window and valid `arr_usd` strictly greater than USD 50M.
- `ai_articles_enriched.csv` must contain exactly the 17 columns in Appendix A, in exactly that order, including `embedding`.
- If semantic search is not implemented, use a documented null representation for `embedding`. Never fabricate embeddings.
- The ARR fact must include only valid ARR observations, retain multiple articles/observations for the same company and link back to the source article and resolved company where available.
- Every source article remains traceable in the enriched/audit outputs, even when values are invalid or company matching fails.
- Use deterministic IDs, stable schemas and controlled output replacement so identical inputs and configuration yield logically identical results.

---

## 5. Quality gates and execution protocol

Work in stages and report progress honestly.

### Stage 1 — Source inspection and profiling

Before implementation, inspect both source datasets and this prompt.

Report actual findings rather than assumptions.

Profile at least:

- Source file availability and readability.
- Actual CSV and JSON schemas.
- Row counts.
- Required and optional columns.
- Null and blank counts.
- Candidate article identifiers and their uniqueness.
- Exact duplicate source rows.
- Potential duplicate articles.
- Company-name variations and metadata matching coverage.
- Revenue formats, currencies, missing values and invalid values.
- Publication-date formats and ambiguous date examples.
- Category distributions.
- Relevant metadata distributions, including industry and employee count.

Do not invent source-data facts or assume examples in this prompt represent the actual dataset.

### Stage 2 — Decision checkpoint

Before implementation, report proposed decisions for:

- Article ID generation and collision handling.
- Duplicate source-record handling.
- ARR observation ID and grain.
- Ambiguous date handling based on observed source patterns.
- Revenue precision and rounding.
- Company aliases and whether fuzzy matching is actually necessary.
- Null and missing metadata handling.
- Embedding fallback.
- Input/output storage paths for local execution and Databricks.

Clearly classify each decision as:

1. Assignment requirement.
2. Finalized engineering decision.
3. Open assumption requiring confirmation.

Do not silently turn an unresolved assumption into a business rule.

### Stage 3 — Repository and configuration

Create the complete repository structure and configuration.

### Stage 4 — Bronze

Implement ingestion and raw preservation.

### Stage 5 — Silver

Implement and test revenue, date and category transformations.

Implement company matching, enrichment, company age and size.

### Stage 6 — Gold

Build and validate Gold models and relationships.

### Stage 7 — Filtering and exports

Implement the AI filter and exact 17-column export.

### Stage 8 — Quality and reliability

Implement audit outputs, logging/counts, rerun safety and schema checks.

### Stage 9 — Tests and documentation

Complete tests, README, ARCHITECTURE, AGENTS, requirements and this prompt.

### Stage 10 — Execution and optional bonuses

Run all locally feasible tests and the complete pipeline if input files and runtime are available.

Execute in Databricks Free Edition when access is available.

Only after all mandatory requirements and tests pass, consider semantic search or DuckDB.

Before declaring completion, provide a checklist mapping every requirement and evaluation criterion to its implementation location and evidence.

Report:

- Test commands and actual results.
- Databricks execution status.
- Row counts, if actually measured.
- Assumptions and decisions.
- Limitations and outstanding work.

Never claim a test, pipeline run or Databricks validation passed unless it was actually executed.

---

## 6. Evaluation priorities

The work will be assessed on:

- Data-model and architecture quality.
- Pipeline correctness and reliability.
- Treatment of messy and invalid records.
- Clarity of lineage from analytical outputs to source records.
- Handling of backfills and schema changes.
- Quality and relevance of tests.
- Clarity of communication and ability to explain trade-offs in a 60-minute review.
- Usefulness of semantic search if the optional bonus is attempted.

Prioritize correctness, auditability, tests, documentation and a clean runnable project over unnecessary complexity or optional features.

The project should be ready for a technical review in which its architecture, assumptions, trade-offs and implementation decisions can be explained and demonstrated, including focused follow-up changes.

---

# Appendix A — Complete Project Requirements Specification

# TechPulse Analytics — Project Requirements Specification

**Project:** TechPulse Analytics  
**Repository:** `techpulse-analytics`  
**Architecture:** Lightweight Medallion (Bronze → Silver → Gold)  
**Processing:** PySpark  
**Execution:** Databricks Free Edition  
**Sources:** CSV + JSON  
**Required outputs:** One final `ai_articles_enriched.csv` in `data/output/`; modeled warehouse table CSV add-ons in `data/processing/gold/`  
**Database:** Optional DuckDB only; not required for the core pipeline

---

## 1. Objective

Build a reproducible PySpark batch pipeline that ingests technology-news articles and company metadata, cleans and standardizes the data, enriches articles with company information, models article-reported Annual Recurring Revenue (ARR) observations over time, and exports query-ready CSV datasets.

The implementation must be compact, testable, auditable, reliable on reruns, and straightforward to explain and extend during a 60-minute technical review. Avoid production infrastructure that is not required by the assignment.

For this exercise, every valid source `revenue` value is interpreted as ARR reported by the article as of its `published_date`. Call the normalized metric `arr_usd`. Preserve raw values and source lineage. Never present article-reported ARR as verified company master data.

## 2. Finalized decisions and scope

The following are the finalized implementation choices for this portfolio project. They should not be misrepresented as mandatory technologies from the original assignment.

- Use PySpark for ingestion, transformations, joins, modelling and CSV generation.
- Run the pipeline in Databricks Free Edition.
- Use a lightweight Bronze → Silver → Gold design.
- Use the supplied `tech_news.csv` and `company_metadata.json`.
- Export each modeled Gold table as its own CSV.
- Do not require a database. DuckDB is optional.
- Semantic search is a bonus and must not delay mandatory deliverables.
- Do not require Delta Lake, DLT/Lakeflow, streaming, Airflow, APIs, dashboards, Terraform, Kubernetes or paid cloud services.
- Keep paths configurable. Do not hardcode a personal workspace path.
- Keep the implementation small and cohesive. Do not create one Python module per individual transformation unless code size or cohesion later justifies it.
- The supplied metadata is the assignment's source of truth; do not silently replace it with real-world company facts.

The original assignment permits local Python/Pandas or PySpark. PySpark and Databricks are the selected engineering approach for this implementation.

## 3. Repository setup and data-folder conventions

The GitHub repository may initially be empty. The coding agent is expected to create the project files, documentation, tests, configuration and `.gitignore` from this specification. Do not assume README, dependency or source files already exist.

Required repository structure:

```text
techpulse-analytics/
├── data/
│   ├── input/                  # Original source CSV and JSON files (local working copy)
│   ├── processing/
│   │   ├── bronze/             # Optional persisted raw/intermediate data
│   │   ├── silver/             # Optional persisted cleaned/enriched data
│   │   └── gold/               # Three modeled-table CSV add-ons
│   ├── quality/
│   │   ├── logs/               # Pipeline and validation logs
│   │   └── reports/            # Optional quality/unmatched CSV reports
│   └── output/                 # ai_articles_enriched.csv only
├── notebooks/
│   └── techpulse_pipeline.py   # Databricks notebook or runnable entry point, as appropriate
├── src/
│   └── techpulse/
│       ├── __init__.py
│       ├── main.py
│       ├── config.py
│       ├── bronze/
│       │   ├── __init__.py
│       │   └── ingestion.py
│       ├── silver/
│       │   ├── __init__.py
│       │   ├── cleaning.py
│       │   ├── enrichment.py
│       │   └── validation.py
│       ├── gold/
│       │   ├── __init__.py
│       │   ├── models.py
│       │   └── exports.py
│       └── semantic_search.py  # Optional bonus; add only if implemented
├── tests/
│   ├── conftest.py
│   ├── test_ingestion.py
│   ├── test_cleaning.py
│   ├── test_enrichment.py
│   ├── test_models.py
│   └── test_exports.py
├── requirements.txt
├── README.md
├── ARCHITECTURE.md
├── PROMPT.md
├── AGENTS.md
└── .gitignore
```

Keep the data directories above in the repository. The default local pipeline persists CSV checkpoints for Bronze and Silver so reviewers can inspect each layer. The agent may consolidate source modules if that makes the implementation clearer. Keep layer boundaries visible without over-modularizing.

`semantic_search.py` is optional and should be created only if the bonus is implemented.

`PROMPT.md` is the authoritative specification. Do not create a duplicate `REQUIREMENTS.md` unless a genuinely separate document is needed for a specific purpose.

### 3.1 Data-folder responsibilities

**`data/input/` contains the original source files used by the pipeline:**

- `tech_news.csv`
- `company_metadata.json`

These are inputs, not generated files. Keep the original source values unchanged. If the assignment data cannot be published, do not commit it to the public GitHub repository. The local/Databricks working copy can still use it. If public examples are useful, create small synthetic samples and clearly label them as synthetic.

**`data/processing/bronze/`** contains `tech_news_bronze.csv` and `company_metadata_bronze.csv`. Preserve the raw article fields, source metadata and lineage; flatten company JSON to one row per company. Do not filter invalid records in Bronze.

**`data/processing/silver/`** contains `articles_silver.csv`, after parsing, category standardization and company enrichment. Preserve all articles, raw inputs, and parse/match statuses; invalid or unmatched values remain visible.

**`data/processing/gold/`** contains the three modeled-table CSV add-ons (`dim_company.csv`, `articles_enriched.csv`, and `fact_arr_observation.csv`) requested by the original warehouse-modeling assignment. Keep them out of `data/output/`.

**`data/quality/logs/`** contains pipeline and validation logs. Write a unique timestamped log file for every run as well as console diagnostics where practical; do not append all runs to one file.

**`data/quality/reports/`** contains optional audit reports, such as `data_quality_issues.csv` and `unmatched_companies.csv`. These are not mandatory Gold deliverables.

**`data/output/` contains only the single final assignment deliverable:**

- `ai_articles_enriched.csv`

These are outputs, not source inputs. Keep generated outputs out of Git by default unless there is a deliberate reason to publish small, safe sample outputs. `.gitignore` must ignore generated output files while allowing a documented sample-output folder or sample files if needed.

The pipeline must accept configurable input, model-add-on, final-output, quality-report and log paths so the same code can run locally or in Databricks. Databricks may use a Unity Catalog Volume or another supported file location; do not assume a local repository path is directly available to serverless compute.

## 4. Inputs and source preservation

### 4.1 Source files

1. `tech_news.csv` — technology-news article records.
2. `company_metadata.json` — company metadata keyed by company name.

The JSON contains company names as top-level keys. Flatten it into one row per company before joining.

### 4.2 Preservation and lineage

- Retain all source article records, including records with missing/invalid revenue, dates, categories or unmatched companies.
- Preserve original source fields required for audit and debugging.
- Do not silently drop records because parsing or matching fails.
- Add deterministic identifiers and source-lineage fields.
- Record quality outcomes using flags and/or a separate audit output.

Include suitable fields such as:

- `article_id` — stable article identifier.
- `source_file` and, where practical, `source_record_id`.
- `raw_revenue` and `raw_published_date`.
- `company_name_raw` and resolved company identity.
- `revenue_parse_status`, `date_parse_status` and `company_match_status`.

If the source provides a unique article identifier, use it after validating its presence and uniqueness.

If the source does not provide a unique article key:

- Derive a stable key from suitable source fields.
- Document the key-generation logic.
- Test for collisions.
- Ensure the key is independent of Spark partition order and row-processing order.
- Do not use random UUIDs, generated row numbers or processing-order-dependent IDs as durable business keys.

Inspect duplicate records before choosing a deduplication policy.

- Distinguish exact duplicate source rows from separate articles.
- Preserve distinct articles even when they report the same company, publication date or ARR value.
- Do not deduplicate valid ARR observations merely because their company, date or amount matches.
- Remove exact duplicate source records only when the source evidence and documented identity policy justify it.

## 5. End-to-end architecture

```text
SOURCE FILES
  tech_news.csv + company_metadata.json
              |
              v
BRONZE — RAW INGESTION
  - Read CSV and JSON with PySpark
  - Flatten company JSON
  - Preserve original values and source lineage
  - Retain all source records
              |
              v
SILVER — CLEANING & ENRICHMENT
  - Normalize revenue into integer USD ARR
  - Parse dates and derive calendar attributes
  - Standardize article categories
  - Resolve company aliases and validate matches
  - Join company metadata
  - Derive company age and size category
  - Add data-quality flags and capture exceptions
              |
              v
GOLD — BUSINESS DATA MODEL
  - dim_company
  - articles_enriched
  - fact_arr_observation
  - ai_articles_enriched (filtered downstream dataset)
              |
              v
CSV EXPORTS
  - `ai_articles_enriched.csv` in `data/output/`
  - One CSV for each modeled warehouse table under `data/processing/gold/`
  - Optional audit reports in data/quality/reports/
  - Run/validation log in data/quality/logs/
```

### 5.1 Bronze — raw ingestion

Purpose: read and preserve source data with minimal interpretation.

- Read both source files using Spark.
- Use explicit schemas where practical; do not blindly infer types for messy fields.
- Flatten the company JSON into a company DataFrame.
- Preserve raw revenue, date, category and company-name values.
- Add source/ingestion metadata.
- Do not filter invalid records in Bronze.
- Preserve sufficient source information to trace each article through subsequent transformations.

For this assignment, persist Bronze checkpoints as CSV for local inspection: raw article rows with source lineage in `data/processing/bronze/tech_news_bronze.csv`, and flattened company metadata in `data/processing/bronze/company_metadata_bronze.csv`. Preserve invalid values; Bronze performs no quality-based row filtering. Delta persistence is not required.

### 5.2 Silver — cleansing and enrichment

Purpose: apply reusable transformations, validation, enrichment and data-quality checks.

Keep responsibilities grouped into a small number of cohesive modules:

- `cleaning.py`: revenue/ARR parsing, date normalization/calendar attributes, category standardization.
- `enrichment.py`: company alias resolution, metadata matching/join, company age and size derivation.
- `validation.py`: required-column checks, parse/match statuses, duplicate checks, referential checks and quality issue capture.

These are logical responsibilities, not a requirement to split every function into a separate file.

### 5.3 Gold — business models and exports

Purpose: create queryable business datasets with documented grains and relationships.

- `models.py` builds the company dimension, enriched article dataset, ARR observation fact and AI article dataset.
- `exports.py` writes stable CSV outputs and handles Spark's directory-based CSV behavior so the deliverable filenames are clear.
- Keep file writing separate from business transformation logic.

## 6. Detailed cleansing and transformation requirements

### 6.1 Revenue / ARR normalization

Normalize source `revenue` into integer USD named `arr_usd`.

- USD: no currency conversion.
- EUR: multiply by 1.1.
- GBP: multiply by 1.27.
- JPY: divide by 150.
- Parse forms such as `$5.2B`, `$5,200,000,000`, `5.2 billion`, `500M USD` and equivalent supported forms.
- Support ranges such as `$10M - $20M` by calculating the midpoint before conversion.
- Handle case, whitespace, commas, currency symbols and scale suffixes.
- Handle null, blank, `N/A`, `Not disclosed` and equivalent missing/undisclosed values.
- Return valid normalized amounts as integers.
- Invalid/missing/undisclosed values must not become valid ARR observations.
- Never silently convert unrecognized strings to zero.
- Preserve raw input and parse status/reason.

Use decimal arithmetic for financial parsing and currency conversion rather than binary floating-point arithmetic.

Document the integer conversion and rounding convention. Use a consistent, tested rounding rule, such as `ROUND_HALF_UP`, unless the source or evaluator specifies another convention.

For ranges:

1. Parse the lower and upper bounds.
2. Calculate the midpoint in the source currency.
3. Apply the applicable currency conversion.
4. Round once at the final integer USD conversion step.

Suggested statuses: `VALID`, `MISSING`, `UNDISCLOSED`, `INVALID`, `UNSUPPORTED_CURRENCY`. Document additional assumptions.

### 6.2 Publication-date normalization

Normalize `published_date` to Spark `DateType` or a clearly documented datetime-compatible representation.

- Handle ISO dates and timestamps.
- Handle US-style and EU-style dates.
- Handle textual date formats present in the source.
- Retain records with missing or invalid dates, with status flags.
- Extract `published_year`, `published_quarter` and `published_month`.
- Preserve raw date and parse status.

Inspect the actual source date patterns before selecting an ambiguous numeric-date convention.

- Parse unambiguous formats deterministically.
- If the source clearly follows one numeric-date convention, document and apply it consistently.
- If the intended convention cannot be established, flag ambiguous values rather than silently guessing.
- Do not apply different interpretations to similar ambiguous values without a documented reason.

### 6.3 Category standardization

Create a documented mapping in code and standardize equivalent labels.

Examples:

- AI/ML, AI & ML, Artificial Intelligence, Machine Learning → `AI_ML`
- Cloud-related variants → `CLOUD_COMPUTING`
- FinTech variants → `FINTECH`
- Security, InfoSec, Cybersecurity variants → `CYBERSECURITY`

Normalize case and whitespace. Preserve the raw category. Use a documented fallback for unknown categories; do not silently classify unrelated categories as AI.

### 6.4 Company metadata validation and enrichment

- Flatten the company JSON into one company record per metadata key.
- Use an explicit alias map first for known variations (e.g. AWS / Amazon Web Services; Nvidia / NVIDIA Corporation; Open AI / OpenAI Inc.).
- Fuzzy matching may be a cautious fallback only if source profiling demonstrates a genuine need.
- If fuzzy matching is implemented, use a documented conservative threshold and ensure the best match is sufficiently separated from the runner-up.
- Do not force uncertain or ambiguous matches.
- Retain unmatched article records and mark them as unmatched.
- Export or log unmatched company names for review.
- Join metadata using resolved company identity.
- Include available `industry`, `founded_year`, `headquarters`, `employee_count`, `is_public` and `stock_ticker`.
- Treat supplied metadata as authoritative for this exercise, even if it differs from real-world information.

Treat the supplied JSON as the metadata snapshot provided for the exercise. Do not claim that its values represent historically accurate company information at every article publication date. Historical metadata or SCD Type 2 modelling is outside the current scope unless additional historical snapshots are provided.

### 6.5 Derived company attributes

Calculate:

- `company_age` = publication year minus `founded_year`, with null handling and documented convention.
- `company_size_category`:
  - `Small`: fewer than 10,000 employees.
  - `Medium`: 10,000 through 30,000 inclusive.
  - `Large`: more than 30,000.
  - Unknown employee count: null or documented `UNKNOWN`.

Do not treat negative company age as valid; flag inconsistent founded dates.

Missing `founded_year` or `employee_count` must remain null or use a clearly documented unknown representation. Do not invent values.

### 6.6 AI-related eligibility

An article is AI-related when **either**:

- Standardized article category is `AI_ML`, **or**
- Company metadata industry indicates AI/ML.

Do not rely on article category alone or company industry alone.

## 7. Gold data model and table grains

Choose clear keys and document relationships.

### 7.1 `dim_company`

**Grain:** one row per resolved company identity.

Suggested fields:

`company_id`, `company_name`, `industry`, `founded_year`, `headquarters`, `employee_count`, `is_public`, `stock_ticker`, `company_size_category`.

Do not store article-specific ARR as a company master attribute.

### 7.2 `articles_enriched`

**Grain:** one row per source article.

Suggested fields:

- `article_id`, `title`, `company_id`, `company_name`, `company_name_raw`
- `published_date`, `published_year`, `published_quarter`, `published_month`
- `category`, `category_raw`, `raw_revenue`, `arr_usd`
- `summary`, `url` and other useful source fields when available
- Company metadata fields needed for convenient analysis
- `company_age`, `company_size_category`
- Parse, data-quality and company-match statuses
- Source lineage fields

This table may contain null `arr_usd` and unmatched companies.

### 7.3 `fact_arr_observation`

**Grain:** one valid ARR observation reported by one source article for one company at the article's publication date.

Suggested fields:

`arr_observation_id`, `article_id`, `company_id`, `company_name`, `observation_date`, `observation_year`, `observation_quarter`, `observation_month`, `arr_usd`, `raw_revenue`, and relevant source-lineage fields.

Requirements:

- Include only valid parsed ARR values.
- Every observation must link to its source article and resolved company identity where available.
- Multiple articles for the same company remain separate observations; do not overwrite history.
- Invalid/missing/undisclosed ARR remains traceable in enriched articles and/or quality output, but is excluded from the fact.
- Use deterministic observation IDs and rerun-safe outputs.
- Do not deduplicate separate articles merely because they report the same company, date or ARR amount.

Document how latest ARR and quarterly ARR views should be derived:

- **Latest ARR:** Select the latest valid observation for each company by observation date.
- If multiple valid observations exist for the same company on the same date, apply a documented deterministic tie-breaker. Do not arbitrarily select a row based on Spark processing order.
- **Quarterly ARR:** Select the latest valid observation for each company within each company-quarter.
- Do not sum ARR observations across articles or dates. ARR observations represent reported values at points in time, not additive transactions.

### 7.4 Relationships

- `dim_company.company_id` → `articles_enriched.company_id`
- `dim_company.company_id` → `fact_arr_observation.company_id`
- `articles_enriched.article_id` → `fact_arr_observation.article_id`

Choose consistently whether unmatched companies have a null company key or a controlled unknown member. Preserve raw company names either way.

## 8. Required AI article export

Generate `ai_articles_enriched.csv` with records meeting **all** conditions:

1. Article category is AI/ML **OR** company industry is AI/ML.
2. Publication date is from 2022-01-01 through 2024-12-31 inclusive.
3. `arr_usd` is valid and strictly greater than 50,000,000 USD.

Include exactly these 17 columns, in this order:

1. `article_id`
2. `title`
3. `company_name`
4. `published_date`
5. `category`
6. `arr_usd`
7. `summary`
8. `url`
9. `industry`
10. `founded_year`
11. `headquarters`
12. `employee_count`
13. `is_public`
14. `stock_ticker`
15. `company_age`
16. `company_size_category`
17. `embedding`

The `embedding` column is part of the required schema.

If semantic search is deferred:

- Retain the `embedding` column.
- Represent unavailable embeddings consistently as null, serialized as an empty CSV field using the documented CSV null convention.
- Do not generate fake, placeholder or fabricated vectors.
- Document that embeddings were not generated because the optional semantic-search bonus was deferred.

If semantic search is implemented, populate embeddings using the documented model and serialization format.

This AI export does not replace the modeled Gold CSVs.

## 9. Optional bonus — semantic search and hybrid querying

Only begin after core outputs and tests pass.

### 9.1 Embeddings

- Generate embeddings from article `title` + `summary`.
- Prefer `sentence-transformers` `all-MiniLM-L6-v2` or a reasonable equivalent.
- Persist embeddings in a reusable serialized format; avoid recomputing on every search.
- Document model name, dimensions and serialization format.
- Account for Databricks Free Edition package/network restrictions.
- Do not make the mandatory pipeline dependent on model downloads or external embedding services.

### 9.2 Similarity search

- Implement cosine similarity.
- Provide `find_similar_articles(query_text, top_k=5)`.
- Return article IDs and similarity scores.
- Exclude the article itself when finding nearest neighbors.
- Add `top_similar_articles` containing the top three other article IDs per article.

### 9.3 Hybrid querying

- DuckDB may optionally support SQL filters combined with vector similarity.
- A DuckDB database file is optional.
- Required CSV outputs remain mandatory regardless.

## 10. CSV output requirements

### Final assignment output

- `data/output/ai_articles_enriched.csv`

### Modeled-table CSV add-ons

- `data/processing/gold/dim_company.csv`
- `data/processing/gold/articles_enriched.csv`
- `data/processing/gold/fact_arr_observation.csv`

### Optional audit reports (not mandatory Gold outputs)

- `data/quality/reports/data_quality_issues.csv`
- `data/quality/reports/unmatched_companies.csv` (may be combined with the quality report if clearly documented)

### Requirements

- Stable column names and documented schemas.
- Correct data types before serialization.
- Headers and consistent null representation.
- Keep `data/output/` limited to `ai_articles_enriched.csv`; put the three modeled-table CSV add-ons under `data/processing/gold/` and optional audit reports under `data/quality/reports/`.
- Write a unique timestamped pipeline and validation log under `data/quality/logs/` for each run, as well as to the console when practical.
- Empty result sets must still produce a valid header/schema.
- One documented pipeline entry point regenerates Bronze/Silver CSV checkpoints, the AI deliverable, modeled-table CSV add-ons, optional quality reports and a new timestamped log for each run.
- Handle Spark's directory-based CSV output explicitly; do not assume a Spark output folder is itself a single CSV file.
- Reruns must replace/rebuild outputs or otherwise avoid appending duplicate records.
- For this small assignment dataset, a single CSV file per required output is acceptable.
- Do not generalize single-partition CSV writing as a requirement for large-scale production datasets. Avoid unnecessary `coalesce(1)` operations on large datasets.

## 11. Data quality, logging and rerun reliability

Validate:

- Input file presence/readability and required columns.
- Stable article IDs.
- Revenue parse statuses and invalid values.
- Date parse statuses and invalid values.
- Category standardization.
- Company match rates and unmatched companies.
- Duplicate article and ARR observation IDs.
- Fact-to-article and fact-to-company referential integrity.
- AI filter correctness.
- Output existence and schema.

Log useful counts:

- Input rows.
- Valid, missing, undisclosed, invalid and unsupported-currency revenue rows.
- Valid/invalid/ambiguous dates.
- Matched/unmatched companies.
- Row counts per Gold output.
- Duplicate and quality-check failures.

Same inputs and configuration must produce logically identical outputs. A rerun must not append duplicate modeled records.

### Backfills

For this batch project, a backfill means rerunning the pipeline against the complete historical input set or a documented selected input period.

Deterministic keys and controlled output replacement must make this safe.

Explain how the design could later support incremental processing without implementing a complex incremental framework now.

### Schema changes

Validate expected source columns at ingestion.

Handle optional new columns without breaking the pipeline where practical; fail clearly when required columns are missing or incompatible.

Keep output schemas stable and document intentional schema changes.

## 12. Testing requirements

Use `pytest`. Test transformation logic independently from Databricks notebooks where practical.

At minimum cover:

- Revenue symbols, commas, B/M suffixes, words such as billion, EUR, GBP and JPY.
- Ranges and midpoint conversion.
- Decimal precision and rounding boundaries.
- Null, blank, N/A, Not disclosed, invalid and unsupported currency.
- ISO, US, EU, textual, timestamp, missing, invalid and ambiguous date cases.
- Category mappings and unknown-category behavior.
- Exact company matches, aliases, unmatched names and cautious fuzzy fallback if implemented.
- Company age and null/negative handling.
- Size boundaries: 9,999; 10,000; 30,000; 30,001.
- AI category OR industry rule, date boundaries and ARR strictly greater than $50M.
- ARR fact grain, lineage, invalid ARR exclusion and multiple observations per company.
- Stable IDs, collision handling and rerun duplicate prevention.
- Exact duplicate source-row handling.
- Output schemas and required filenames.
- Empty output datasets and header-only CSV generation.

Use small deterministic fixtures. Tests must not require external network access or model downloads.

If semantic search is implemented, test vector similarity with local sample vectors separately from embedding-model integration.

## 13. Databricks execution

- Explain how to upload/access the source files in Databricks, preferably through a Unity Catalog Volume if available.
- Keep input, output, quality-report and log paths configurable.
- Use the Spark runtime supplied by Databricks; do not install a conflicting standalone PySpark version in the workspace.
- Provide a notebook or Python entry point to run the complete pipeline.
- Reuse shared transformation code from `src/`; do not duplicate pipeline transformations inside the notebook.
- Explain any dependency installation needed.
- Account for Free Edition serverless restrictions and possible package/network limitations.
- Do not depend on paid Databricks features.
- Document how code changes made in Databricks are committed and pushed back to GitHub.
- Avoid simultaneous uncoordinated edits to the same file in Databricks and the local coding agent.

## 14. Expected deliverables and documentation

The submission must include:

1. Source code, including test coverage.
2. `README.md`.
3. `ARCHITECTURE.md` (Data Architecture Document).
4. `requirements.txt` (Python dependencies, not a separate requirements specification).
5. Generated `data/output/ai_articles_enriched.csv`.
6. One CSV file under `data/processing/gold/` for each modeled warehouse table.
7. Optional local DuckDB database file.

### README.md must explain

- Project purpose and architecture overview.
- System requirements and prerequisites.
- Installation and dependency setup.
- Input file placement/configuration.
- How to run the pipeline.
- How to regenerate every required CSV output.
- How to run tests.
- Output descriptions, table grains and example queries/usage.
- Important assumptions and limitations.
- Optional semantic-search setup and usage, if implemented.
- Difference between local testing and Databricks execution.
- How to access input files and export outputs in Databricks.

### ARCHITECTURE.md must explain

- Source-to-target flow and Medallion layers.
- Data model, table grains, keys and relationships.
- ARR observation semantics and lineage to source articles.
- Data-quality and exception-handling strategy.
- Rerun/idempotency and backfill approach.
- Source/output schema-change handling.
- How latest ARR and quarterly ARR views should be derived.
- How this local batch design could evolve into reliable scheduled production processing, without implementing unnecessary infrastructure now.

## 15. GitHub hygiene

- Repository name: `techpulse-analytics`.
- Use meaningful commits and review diffs.
- Do not commit credentials, tokens, personal workspace configuration or secrets.
- Do not publish the original assignment document or supplied datasets unless sharing terms explicitly allow it.
- Do not commit generated outputs by default; include only safe, small sample outputs when useful.
- `.gitignore` should cover virtual environments, caches, notebook checkpoints, local secrets/configuration and generated outputs while allowing required documentation and source code.
- Keep GitHub as the central version-control source.
- Preserve a clean commit history and avoid committing unrelated generated files.

## 16. Non-functional requirements and exclusions

The implementation must be correct, auditable, reproducible, maintainable, testable, efficient for the supplied dataset and explainable.

Do not add unless justified by a specific requirement:

- Streaming or real-time ingestion.
- Airflow or other orchestration platforms.
- DLT/Lakeflow.
- Mandatory Delta Lake.
- Mandatory database/warehouse service.
- REST APIs, UI, dashboards or web application.
- Terraform, Kubernetes or production cloud provisioning.
- Large-scale fuzzy matching infrastructure.
- Complex configuration frameworks.
- Unrequested monitoring platforms or additional data sources.

Keep the implementation proportionate to the assignment and portfolio objective.

## 17. Definition of done

1. Both source files are read successfully using PySpark.
2. Bronze, Silver and Gold responsibilities are clear.
3. Raw values and article lineage are retained.
4. Revenue is normalized to integer USD ARR with invalid/missing values handled explicitly.
5. Financial precision and rounding behavior are documented and tested.
6. Dates and categories are standardized with assumptions documented.
7. Company metadata is flattened, validated, joined and enriched; unmatched companies remain flagged.
8. Company age and size follow the specified rules.
9. Company dimension, enriched article dataset and ARR observation fact have documented grains, keys and relationships.
10. Multiple observations for one company are retained over time.
11. Latest and quarterly ARR derivation rules are documented.
12. `ai_articles_enriched.csv` has the exact filter and 17 specified columns.
13. The `embedding` column is populated only when genuine embeddings are generated; otherwise it uses the documented null representation.
14. Every modeled Gold table is exported to its own CSV.
15. Quality checks, logging and rerun-safe behavior are implemented.
16. Tests cover required transformations, boundaries and modelling cases.
17. README and architecture documentation are complete.
18. The complete pipeline is executed and validated in Databricks Free Edition.
19. Semantic search is attempted only after all mandatory requirements are satisfied.

---

## 18. Coding-agent rules

- Treat this document and the original assignment as the source of truth.
- Do not invent business requirements or source-data facts.
- Distinguish assignment requirements, engineering decisions and open assumptions.
- Inspect actual source data before making data-dependent decisions.
- Do not create every suggested file as an empty placeholder.
- Keep Python modules grouped by Bronze/Silver/Gold responsibilities; split further only when justified.
- Do not add dependencies or infrastructure without a clear need.
- Before changing working code, explain the defect or requirement motivating the change.
- Make focused changes and review diffs; do not rewrite the repository during revisions.
- Never claim a test or Databricks run passed unless it was actually executed.
- Report completed requirements, incomplete requirements, assumptions, test results and known issues honestly.
- Preserve working behavior during revisions.
- For ambiguity, document an explicit, defensible assumption and choose the simplest implementation. If the ambiguity affects business correctness, report it before proceeding.
- Prioritize mandatory deliverables over optional semantic search.
- Update documentation and tests whenever behavior or output schemas change.

