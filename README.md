# TechPulse Analytics

TechPulse Analytics is a local PySpark batch pipeline for technology news articles and the supplied company metadata. It uses a lightweight Bronze → Silver → Gold flow and writes inspectable CSV checkpoints and analytical outputs.

## Run locally (Windows PowerShell)

Run these steps from the repository root.

### 1. Check the prerequisites

Install Python 3.11 or newer and Java 17. Both commands should work in PowerShell:

```powershell
python --version
java -version
```

PySpark needs Java available on `PATH`. If `java` is not recognized, install a Java 17 JDK and reopen PowerShell.

### 2. Create and activate a virtual environment

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

If activation is blocked by PowerShell's execution policy, do not continue to the install step yet. Run this command in the same terminal, then activate again:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.venv\Scripts\Activate.ps1
```

Confirm that `(.venv)` appears at the start of the PowerShell prompt before continuing. Dependencies must be installed while this environment is active.

### 3. Install and verify the Python dependencies

```powershell
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -c "import pyspark, pytest; print('pyspark', pyspark.__version__, 'pytest', pytest.__version__)"
```

### 4. Place the input files

Copy the original files into `data/input/` with these names:

```text
data/input/tech_news.csv
data/input/company_metadata.json
```

Do not edit the source files to make the pipeline run. The input files are ignored by Git and may be excluded from a public repository when their sharing terms require it.

### 5. Run the pipeline

```powershell
$env:PYTHONPATH = "src"
$env:PYSPARK_PYTHON = (Get-Command python).Source
python -m techpulse.main --input-dir data/input --model-dir data/processing/gold --output-dir data/output
```

Set `PYSPARK_PYTHON` while the virtual environment is active so Spark workers use the same Python installation that has PySpark installed. This is especially important on Windows, where the `python` command can resolve to a Microsoft Store alias. The pipeline also writes Bronze and Silver checkpoints, quality reports and a uniquely timestamped log to their default folders described below. To run with non-default locations, see the available flags with `python -m techpulse.main --help`.

### 6. Run the tests

```powershell
python -m pytest
```

To show line-by-line source coverage in the terminal:

```powershell
python -m pytest --cov=techpulse --cov-report=term-missing
```

## Pipeline layers and files

- **Bronze** preserves the source values and adds ingestion lineage. Checkpoints are `data/processing/bronze/tech_news_bronze.csv` and `data/processing/bronze/company_metadata_bronze.csv`.
- **Silver** parses and standardizes fields, enriches articles with company metadata, and records quality flags while retaining source articles. The checkpoint is `data/processing/silver/articles_silver.csv`.
- **Gold** produces stable analytical tables and the final assignment dataset. The three modeled-table add-ons are written under `data/processing/gold/`.
- **Quality reports** are written under `data/quality/reports/`; each run's log is written as `data/quality/logs/techpulse_<timestamp>.log`.

Only `data/output/ai_articles_enriched.csv` is the final assignment output. Other generated CSVs are intermediate checkpoints, modeled-table add-ons or quality reports, kept in their respective folders. Generated files in these folders are ignored by Git. Reruns regenerate outputs at these paths and remove stale copies of the three model add-ons and two reports from `data/output/`.

## Output schemas and grain

- `data/output/ai_articles_enriched.csv`: final assignment dataset with the required 17-column projection, filtered to AI/ML category or industry, publication dates from 2022 through 2024 inclusive, and valid ARR strictly above $50M. `embedding` is null; embeddings are not fabricated.
- `data/processing/gold/dim_company.csv`: one row per metadata company; `company_id` is a deterministic key.
- `data/processing/gold/articles_enriched.csv`: one row per source article, preserving raw revenue and date alongside parsing and company-match statuses.
- `data/processing/gold/fact_arr_observation.csv`: one row per article with valid ARR. Its ID derives from the article ID, so repeated company observations remain distinct.
- `data/quality/reports/data_quality_issues.csv`: date and revenue exceptions.
- `data/quality/reports/unmatched_companies.csv`: unmatched source company names and article counts.

The company dimension relates to enriched articles and ARR observations through `company_id`; `article_id` links the fact to its article. For example, `pd.read_csv('data/processing/gold/fact_arr_observation.csv').groupby('company_id').arr_usd.max()` returns the maximum observed ARR per company, not necessarily its latest ARR.

## Data handling notes

Article IDs in the supplied file are unique and preserved; duplicate headlines remain separate article records. Company aliases are applied only for recognizable names, and uncertain matches remain unmatched. Company metadata is used as supplied and is not independently verified. Article revenue is treated as article-reported ARR at publication date, not as verified company master data.

The default numeric-date setting is `flag`: ISO dates, text dates and numeric dates with an unambiguous day are parsed. Dates such as `04/05/2023` remain null and are reported because the source convention is unknown. Use `--ambiguous-numeric-dates month_first` or `day_first` only when the intended convention is confirmed. ARR integer conversion uses Decimal `ROUND_HALF_UP` after currency conversion. Canonical categories include `AI_ML`, `CLOUD_COMPUTING`, `FINTECH`, `CYBERSECURITY`, `DATA_ANALYTICS` and `SOFTWARE`; unknown category text is retained.

CSV snapshots keep each layer easy to inspect and rerun for this assignment. In larger production Spark pipelines, schema-aware columnar formats are commonly used for intermediate layers, while CSV remains useful for exchange and delivery.

