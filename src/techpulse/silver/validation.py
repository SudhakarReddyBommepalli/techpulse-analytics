"""Quality checks and row-level exception collection."""
from pyspark.sql import functions as F

def quality_issues(articles):
    rev=articles.filter(F.col("revenue_parse_status")!="VALID").select(F.col("article_id").cast("string").alias("record_id"),F.lit("revenue").alias("field"),F.col("revenue_parse_status").alias("issue_code"),F.col("revenue_reason").alias("detail"))
    dates=articles.filter(F.col("date_parse_status").isin("INVALID","AMBIGUOUS")).select(F.col("article_id").cast("string").alias("record_id"),F.lit("published_date").alias("field"),F.col("date_parse_status").alias("issue_code"),F.col("date_reason").alias("detail"))
    issues=rev.unionByName(dates)
    if "company_age_status" in articles.columns:
        age=articles.filter(F.col("company_age_status")=="INCONSISTENT_FOUNDED_YEAR").select(F.col("article_id").cast("string").alias("record_id"),F.lit("founded_year").alias("field"),F.lit("INCONSISTENT_FOUNDED_YEAR").alias("issue_code"),F.concat(F.lit("founded_year="),F.col("founded_year").cast("string"),F.lit(" is after publication year "),F.year("published_date").cast("string")).alias("detail"))
        issues=issues.unionByName(age)
    return issues

def assert_unique(df, key, label):
    if df.groupBy(key).count().filter("count > 1").limit(1).count(): raise ValueError(f"Duplicate {label} key: {key}")

def unmatched_companies(articles):
    return articles.filter(F.col("company_match_status")=="UNMATCHED").groupBy("company_name_raw").count().withColumnRenamed("company_name_raw","company_name").withColumnRenamed("count","article_count")

def validate_references(articles, fact, dimension):
    """Fail on broken Gold keys and return normally when relationships are valid."""
    assert_unique(dimension,"company_id","company dimension")
    assert_unique(articles,"article_id","article")
    assert_unique(fact,"arr_observation_id","ARR observation")
    article_ids=articles.select("article_id").distinct()
    if fact.join(article_ids,"article_id","left_anti").limit(1).count(): raise ValueError("ARR fact references an unknown article")
    company_ids=dimension.select("company_id").distinct()
    if fact.filter("company_id IS NOT NULL").join(company_ids,"company_id","left_anti").limit(1).count(): raise ValueError("ARR fact references an unknown company")

def validate_ai_schema(ai_articles, expected_columns):
    if ai_articles.columns != expected_columns:
        raise ValueError(f"AI article schema mismatch: expected {expected_columns}, got {ai_articles.columns}")

