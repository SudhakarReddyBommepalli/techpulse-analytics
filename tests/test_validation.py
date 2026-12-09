import pytest

from techpulse.silver.validation import (
    quality_issues,
    unmatched_companies,
    validate_ai_schema,
    validate_references,
)


def test_quality_issues_include_bad_revenue_dates_and_future_founding_year(spark):
    columns = ["article_id", "revenue_parse_status", "revenue_reason", "date_parse_status", "date_reason", "company_age_status", "founded_year", "published_date"]
    rows = [
        ("A1", "INVALID", "bad revenue", "AMBIGUOUS", "unclear date", "INCONSISTENT_FOUNDED_YEAR", 2030, "2023-01-01"),
        ("A2", "VALID", None, "MISSING", "blank date", "VALID", 2000, "2023-01-01"),
    ]
    issues = quality_issues(spark.createDataFrame(rows, columns)).collect()
    assert {(row.record_id, row.field, row.issue_code) for row in issues} == {
        ("A1", "revenue", "INVALID"),
        ("A1", "published_date", "AMBIGUOUS"),
        ("A1", "founded_year", "INCONSISTENT_FOUNDED_YEAR"),
    }


def test_quality_issues_support_articles_without_age_enrichment(spark):
    from pyspark.sql.types import StructField, StructType, StringType

    schema = StructType([StructField(name, StringType(), True) for name in [
        "article_id", "revenue_parse_status", "revenue_reason", "date_parse_status", "date_reason",
    ]])
    articles = spark.createDataFrame(
        [("A1", "MISSING", "blank", "VALID", None)], schema,
    )
    rows = quality_issues(articles).collect()
    assert len(rows) == 1
    assert (rows[0].field, rows[0].issue_code) == ("revenue", "MISSING")


def test_unmatched_report_aggregates_only_unmatched_names(spark):
    articles = spark.createDataFrame([
        ("Unknown Co", "UNMATCHED"),
        ("Unknown Co", "UNMATCHED"),
        ("OpenAI", "EXACT"),
    ], ["company_name_raw", "company_match_status"])
    rows = unmatched_companies(articles).collect()
    assert [(row.company_name, row.article_count) for row in rows] == [("Unknown Co", 2)]


def test_reference_validation_accepts_valid_keys_and_rejects_duplicates_or_dangling_keys(spark):
    articles = spark.createDataFrame([("A1",)], ["article_id"])
    fact = spark.createDataFrame([("F1", "A1", "C1")], ["arr_observation_id", "article_id", "company_id"])
    dimension = spark.createDataFrame([("C1",)], ["company_id"])
    validate_references(articles, fact, dimension)

    duplicated_dimension = spark.createDataFrame([("C1",), ("C1",)], ["company_id"])
    with pytest.raises(ValueError, match="Duplicate company dimension key"):
        validate_references(articles, fact, duplicated_dimension)

    dangling_article = spark.createDataFrame([("F1", "A2", "C1")], fact.columns)
    with pytest.raises(ValueError, match="unknown article"):
        validate_references(articles, dangling_article, dimension)

    dangling_company = spark.createDataFrame([("F1", "A1", "C2")], fact.columns)
    with pytest.raises(ValueError, match="unknown company"):
        validate_references(articles, dangling_company, dimension)


def test_ai_schema_validator_reports_column_mismatch(spark):
    frame = spark.createDataFrame([("A1",)], ["article_id"])
    validate_ai_schema(frame, ["article_id"])
    with pytest.raises(ValueError, match="AI article schema mismatch"):
        validate_ai_schema(frame, ["article_id", "embedding"])