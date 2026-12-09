from techpulse.gold.models import AI_COLUMNS, ARTICLE_COLUMNS, FACT_COLUMNS

def test_stable_output_contracts():
    assert AI_COLUMNS == ["article_id","title","company_name","published_date","category","arr_usd","summary","url","industry","founded_year","headquarters","employee_count","is_public","stock_ticker","company_age","company_size_category","embedding"]
    assert "raw_revenue" in ARTICLE_COLUMNS and "source_record_id" in ARTICLE_COLUMNS
    assert "arr_observation_id" in FACT_COLUMNS and "article_id" in FACT_COLUMNS




def test_gold_models_keep_grains_and_apply_ai_business_filters(spark):
    from techpulse.silver.cleaning import clean_articles
    from techpulse.silver.enrichment import enrich_articles
    from techpulse.gold.models import build_gold

    article_columns = ["article_id", "title", "company_name", "published_date", "category", "revenue", "summary", "url", "author", "word_count", "source_file", "source_record_id"]
    article_rows = [
        ("A1", "Start boundary", "OpenAI", "2022-01-01", "Artificial Intelligence", "$50000001", "s", "u", "a", "1", "news.csv", "h1"),
        ("A2", "At threshold", "OpenAI", "2024-12-31", "AI", "$50M", "s", "u", "a", "1", "news.csv", "h2"),
        ("A3", "AI industry", "Cohere", "2023-08-15", "SaaS", "$60M", "s", "u", "a", "1", "news.csv", "h3"),
        ("A4", "Too old", "Microsoft", "2021-12-31", "AI", "$70M", "s", "u", "a", "1", "news.csv", "h4"),
        ("A5", "Invalid ARR", "OpenAI", "2023-05-01", "AI", "N/A", "s", "u", "a", "1", "news.csv", "h5"),
        ("A6", "Non AI", "Microsoft", "2023-05-01", "SaaS", "$100M", "s", "u", "a", "1", "news.csv", "h6"),
    ]
    metadata = spark.createDataFrame([
        ("OpenAI", 2015, "San Francisco", 1000, "Software", False, None, "meta.json"),
        ("Cohere", 2019, "Toronto", 1000, "AI/ML", False, None, "meta.json"),
        ("Microsoft", 1975, "Redmond", 200000, "Software", True, "MSFT", "meta.json"),
    ], ["company_name", "founded_year", "headquarters", "employee_count", "industry", "is_public", "stock_ticker", "source_file"])
    cleaned = clean_articles(spark.createDataFrame(article_rows, article_columns))
    enriched = enrich_articles(cleaned, metadata)

    dimension, articles, fact, ai = build_gold(cleaned, metadata, enriched_articles=enriched)
    assert dimension.count() == 3
    assert articles.count() == 6
    assert fact.count() == 5
    assert {row.article_id for row in fact.select("article_id").collect()} == {"A1", "A2", "A3", "A4", "A6"}
    assert {row.article_id for row in ai.select("article_id").collect()} == {"A1", "A3"}
    assert ai.columns == AI_COLUMNS
    assert all(row.embedding is None for row in ai.select("embedding").collect())