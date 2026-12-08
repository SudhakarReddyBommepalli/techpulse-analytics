# TechPulse Analytics

Batch PySpark project that turns technology-news articles and supplied company metadata into auditable company, article and article-reported ARR datasets. It uses Bronze (raw ingestion), Silver (parsing, standardization, enrichment and quality flags), and Gold (stable analytical models and CSV exports).

The pipeline persists inspectable CSV checkpoints at each layer: Bronze writes `tech_news_bronze.csv` and flattened `company_metadata_bronze.csv` under `data/processing/bronze/`; Silver writes `articles_silver.csv` after cleansing and company enrichment under `data/processing/silver/`; Gold modeled-table add-ons go under `data/processing/gold/`. The single final assignment output, `ai_articles_enriched.csv`, is written to `data/output/`. Each run gets a new `techpulse_YYYYMMDD_HHMMSS_microseconds.log` under `data/quality/logs/`; optional quality reports go to `data/quality/reports/`. Generated files in these folders are ignored by Git.

## Requirements and local run

Python 3.11+ and Java 17 are recommended for local PySpark 4.x. `requirements.txt` is for local development only. Databricks supplies Spark; do not install a conflicting PySpark distribution there. On Windows, set `PYSPARK_PYTHON` to the Python executable if Spark workers cannot locate it; the Windows CSV export streams Spark rows to one file because the Hadoop local writer expects `winutils.exe`.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Place `tech_news.csv` and `company_metadata.json` in `data/input/`. Original datasets are ignored by Git and may be omitted from public GitHub when sharing terms do not permit publication. Then run:

```powershell
$env:PYTHONPATH = "src"
python -m techpulse.main --input-dir data/input --model-dir data/processing/gold --output-dir data/output
pytest
```

The default numeric date setting is `flag`: ISO dates, text dates and numeric dates with an unambiguous day are parsed; values such as `04/05/2023` are left null and audited because source convention is not established. Set `--ambiguous-numeric-dates month_first` or `day_first` only when the intended convention is confirmed. ARR integer conversion uses Decimal `ROUND_HALF_UP` after currency conversion. Canonical categories include `AI_ML`, `CLOUD_COMPUTING`, `FINTECH`, `CYBERSECURITY`, `DATA_ANALYTICS`, and `SOFTWARE`; unknown category text is preserved.

## Outputs and grain

- `data/output/ai_articles_enriched.csv`: final assignment deliverable with the exact required 17-column projection, AI/ML category OR industry, dates inclusive 2022–2024, and valid ARR strictly above $50M. `embedding` is null (empty field); semantic search is deferred.
- `data/processing/gold/dim_company.csv`: one row per metadata company; `company_id` is a deterministic key.
- `data/processing/gold/articles_enriched.csv`: one row per source article; preserves raw revenue/date and matching/parse statuses.
- `data/processing/gold/fact_arr_observation.csv`: one row per article with valid ARR; `arr_observation_id` derives from article ID, so repeated company observations remain distinct.
- `data/quality/reports/data_quality_issues.csv`: malformed/ambiguous date and revenue exceptions.
- `data/quality/reports/unmatched_companies.csv`: unmatched raw company name and article count.

## Why Medallion here

Medallion describes the sequence and contract of the data, not a requirement to use a particular storage engine. Bronze preserves source values and adds only ingestion lineage; Silver parses and standardizes fields, enriches company metadata, and flags exceptions while retaining every article; Gold shapes stable analytical tables and the filtered assignment dataset. Persisting small CSV snapshots makes each step reviewable and restartable for this local assignment. A production Spark pipeline would usually use schema-aware columnar storage such as Delta for intermediate layers, while retaining CSV only for exchange/export.

Interview summary: “I keep Bronze faithful to the source, make data-quality decisions explicit in Silver, and expose business-ready grains in Gold. Each layer has a clear contract and lineage, so I can inspect where a value changed, rerun from a checkpoint, and prevent invalid ARR from leaking into the fact table.”

`data/output/` contains only `ai_articles_enriched.csv`. The three modeled-table CSV add-ons are kept under `data/processing/gold/`, and the two optional audit CSVs live under `data/quality/reports/`. Reruns regenerate the files at those paths and remove stale legacy copies of the five add-on/report files from `data/output/`. Override `--model-dir`, `--quality-dir` or `--log-dir` when using another storage location.

`company_id` relates the dimension, enriched articles and fact; `article_id` links the fact to its article. Example with pandas: `pd.read_csv('data/processing/gold/fact_arr_observation.csv').groupby('company_id').arr_usd.max()`; this is a simple maximum, not necessarily the latest observation. Latest ARR should be selected by observation date and a documented tie-breaker.

## Databricks Free Edition

Upload/import the repository into a workspace or Repos checkout. Upload inputs to a Unity Catalog Volume when available, then edit the placeholders in `notebooks/techpulse_pipeline.py` for the workspace source directory and Volume paths for input, output, processing/gold, quality/reports, and quality/logs. Run that Python launcher from a Databricks notebook. It reuses `src/` and the runtime Spark session. Free serverless compute can restrict package installation and network access; this pipeline requires no model downloads or network calls. Export outputs from the configured Volume. Commit Databricks code edits through the linked Git repository after coordinating against local edits.

## Assumptions and limitations

Input article IDs are unique in the supplied file and are preserved. Duplicate headlines are separate article records. Explicit aliases are limited to recognizable names; unrelated or uncertain companies remain unmatched. Metadata is used as supplied and is not independently verified. Article revenue is treated as article-reported ARR at publication date, not verified company master data. Category mapping consolidates common taxonomy variants; unknown categories are retained. Embeddings are not fabricated. Databricks execution is not claimed until run in the user's workspace.

