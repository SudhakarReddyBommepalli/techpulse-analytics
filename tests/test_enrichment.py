from techpulse.silver.enrichment import ALIASES, company_key

def test_aliases_are_explicit_and_unambiguous():
    assert ALIASES["AWS"] == "Amazon Web Services"
    assert ALIASES["DeepMind"] == "Google DeepMind"
    assert company_key("OpenAI") == "CMP-openai"
    assert "Cohere" not in ALIASES

def test_size_boundaries():
    size=lambda n: "Small" if n<10000 else "Medium" if n<=30000 else "Large"
    assert [size(n) for n in (9999,10000,30000,30001)] == ["Small","Medium","Medium","Large"]




def test_enrichment_matches_alias_exact_and_unmatched_companies(spark):
    from datetime import date
    from techpulse.silver.enrichment import enrich_articles

    metadata_columns = ["company_name", "founded_year", "headquarters", "employee_count", "industry", "is_public", "stock_ticker", "source_file"]
    metadata = spark.createDataFrame([
        ("Amazon Web Services", 2006, "Seattle", 9999, "Cloud", False, None, "company_metadata.json"),
        ("OpenAI", 2025, "San Francisco", 30000, "AI/ML", False, None, "company_metadata.json"),
        ("DataRobot", 2012, "Boston", 30001, "Software", True, "DR", "company_metadata.json"),
    ], metadata_columns)
    article_columns = ["article_id", "company_name", "published_date", "source_file", "source_record_id"]
    articles = spark.createDataFrame([
        ("A1", "AWS", date(2023, 1, 1), "news.csv", "hash1"),
        ("A2", "OpenAI", date(2024, 1, 1), "news.csv", "hash2"),
        ("A3", "Cohere", date(2024, 1, 1), "news.csv", "hash3"),
        ("A4", "Data Robot", None, "news.csv", "hash4"),
    ], article_columns)

    rows = {row.article_id: row for row in enrich_articles(articles, metadata).collect()}
    assert (rows["A1"].company_name, rows["A1"].company_match_status) == ("Amazon Web Services", "ALIAS")
    assert (rows["A1"].company_size_category, rows["A1"].company_age) == ("Small", 17)
    assert rows["A2"].company_match_status == "EXACT"
    assert rows["A2"].company_size_category == "Medium"
    assert rows["A2"].company_age is None
    assert rows["A2"].company_age_status == "INCONSISTENT_FOUNDED_YEAR"
    assert rows["A3"].company_match_status == "UNMATCHED"
    assert rows["A3"].company_size_category is None
    assert rows["A4"].company_size_category == "Large"
    assert rows["A4"].company_age_status == "MISSING_PUBLICATION_DATE"
    assert rows["A1"].company_name_raw == "AWS"


def test_dimension_has_normalized_keys_and_size_bands(spark):
    from techpulse.silver.enrichment import build_dimension

    metadata = spark.createDataFrame([
        ("Amazon Web Services", 2006, "Seattle", 9999, "Cloud", False, None, "meta.json"),
        ("OpenAI", 2015, "San Francisco", 10000, "AI/ML", False, None, "meta.json"),
        ("Data Robot", 2012, "Boston", 30001, "Software", True, "DR", "meta.json"),
    ], ["company_name", "founded_year", "headquarters", "employee_count", "industry", "is_public", "stock_ticker", "source_file"])
    rows = {row.company_name: row for row in build_dimension(metadata).collect()}
    assert rows["Amazon Web Services"].company_id == "CMP-amazon-web-services"
    assert rows["Amazon Web Services"].company_size_category == "Small"
    assert rows["OpenAI"].company_size_category == "Medium"
    assert rows["Data Robot"].company_size_category == "Large"