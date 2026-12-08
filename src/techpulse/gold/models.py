"""Gold table models with explicit grains and stable output column order."""
from pyspark.sql import functions as F

AI_COLUMNS=["article_id","title","company_name","published_date","category","arr_usd","summary","url","industry","founded_year","headquarters","employee_count","is_public","stock_ticker","company_age","company_size_category","embedding"]
ARTICLE_COLUMNS=["article_id","title","company_id","company_name","company_name_raw","published_date","published_year","published_quarter","published_month","category","category_raw","raw_revenue","arr_usd","revenue_parse_status","revenue_reason","raw_published_date","date_parse_status","date_reason","summary","url","author","word_count","industry","founded_year","headquarters","employee_count","is_public","stock_ticker","company_age","company_age_status","company_size_category","company_match_status","source_file","source_record_id"]
FACT_COLUMNS=["arr_observation_id","article_id","company_id","company_name","observation_date","observation_year","observation_quarter","observation_month","arr_usd","raw_revenue","source_file","source_record_id"]

def build_gold(articles, metadata, enriched_articles=None):
    from techpulse.silver.enrichment import build_dimension, enrich_articles
    dim=build_dimension(metadata)
    enriched=enriched_articles if enriched_articles is not None else enrich_articles(articles,metadata)
    articles_gold=enriched.select(*ARTICLE_COLUMNS)
    fact=enriched.filter((F.col("revenue_parse_status")=="VALID") & F.col("arr_usd").isNotNull()).withColumn("arr_observation_id",F.concat(F.col("article_id"),F.lit("-ARR"))).withColumn("observation_date",F.col("published_date")).withColumn("observation_year",F.year("published_date")).withColumn("observation_quarter",F.quarter("published_date")).withColumn("observation_month",F.month("published_date")).select(*FACT_COLUMNS)
    ai=enriched.filter((F.col("category")=="AI_ML") | (F.col("industry")=="AI/ML")).filter(F.col("published_date").between("2022-01-01","2024-12-31")).filter((F.col("revenue_parse_status")=="VALID") & (F.col("arr_usd")>50000000)).withColumn("embedding",F.lit(None).cast("string")).select(*AI_COLUMNS)
    return dim,articles_gold,fact,ai

