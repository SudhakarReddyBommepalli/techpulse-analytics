# Architecture

## Flow

`tech_news.csv` and top-level-key `company_metadata.json` are read into Bronze with source filename and source record lineage. Bronze writes `tech_news_bronze.csv` and flattened `company_metadata_bronze.csv`; source values are preserved and no quality-based filtering occurs. Silver writes `articles_silver.csv` after ARR/date/category parsing, alias resolution, metadata joining, derived attributes, and status assignment. It retains invalid/missing values and every input article. Gold exports the three modeled-table CSV add-ons (`dim_company`, `articles_enriched`, and `fact_arr_observation`) to `data/processing/gold/`; the assignment AI projection alone goes to `data/output/ai_articles_enriched.csv`. Quality/unmatched audits go to `data/quality/reports/`.

The local assignment persists Bronze and Silver as CSV checkpoints for review. Each invocation writes a unique `techpulse_YYYYMMDD_HHMMSS_microseconds.log` plus console diagnostics under `data/quality/logs/`. CSV is an intentionally simple inspection format for this small dataset; a scheduled production implementation would generally use Delta or another schema-aware columnar format for intermediate storage.

## Why this is Medallion

The architecture is Medallion because the same records move through explicit quality and modeling contracts: Bronze preserves source facts and adds ingestion lineage; Silver applies parsing, standardization, and company enrichment without dropping failures; Gold publishes query-specific dimensions, facts, and the assignment export. Medallion is the organization of these stages, not a promise that every layer uses Delta or even a persistent table format. Here CSV checkpoints make the small local workflow inspectable. In production, Bronze/Silver would usually use schema-aware, transactional storage while CSV remains an interchange format.

## Models and keys

`dim_company` grain is one metadata company; key `company_id` is a stable normalized name key. `articles_enriched` grain is one source CSV record keyed by stable `article_id`. `fact_arr_observation` grain is one valid article-reported ARR observation, with observation ID derived from article ID; multiple articles for one company remain distinct. The fact links to both company and article where available. Unmatched company keys remain null, and the original name is retained. ARR is associated with the article publication date and is not master data.

`ai_articles_enriched` applies category AI/ML OR company industry AI/ML, publication date 2022–2024 inclusive, and valid ARR > USD 50M. It has the exact required 17 columns. `embedding` is null until the optional semantic feature is implemented.

## Quality and lineage

Raw revenue/date, source filename, source record ID, parse statuses/reasons and raw company name survive into enriched articles. Invalid or unavailable values do not become zero and remain visible. Quality output captures invalid/unsupported revenue and invalid/ambiguous dates; unmatched names have a separate count output. Stable keys, explicit schemas and duplicate key checks protect output consistency.

## Reliability and evolution

Each run rebuilds named CSV outputs (not append), making full-history reruns/backfills repeatable. For incremental production, persist immutable Bronze batches and source checksums, process changed partitions idempotently, and publish versioned Silver/Gold snapshots only after checks pass. Required source columns fail fast; optional source columns can be null. Output schemas are explicitly selected and should change only with reviewed code, tests and docs.

Latest ARR should be derived by ordering valid observations by observation date and then article ID for a deterministic tie-break. Quarterly ARR should select the latest observation in each company-quarter; do not sum ARR, since it is a point-in-time measure. A pragmatic scheduled production evolution is a managed job with secret-free volume paths, persisted Delta Bronze/Silver tables, monitored quality thresholds and atomic publication, without adding those services to this assignment.

