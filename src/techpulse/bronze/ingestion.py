"""Read source files into Spark DataFrames without discarding malformed records."""
import json
from pathlib import Path
from pyspark.sql import functions as F, types as T

ARTICLE_COLUMNS = ["article_id", "title", "company_name", "published_date", "category", "revenue", "summary", "url", "author", "word_count"]
ARTICLE_SCHEMA = T.StructType([T.StructField(c, T.StringType(), True) for c in ARTICLE_COLUMNS])
METADATA_SCHEMA = T.StructType([
    T.StructField("company_name", T.StringType(), False), T.StructField("founded_year", T.IntegerType(), True),
    T.StructField("headquarters", T.StringType(), True), T.StructField("employee_count", T.IntegerType(), True),
    T.StructField("industry", T.StringType(), True), T.StructField("is_public", T.BooleanType(), True),
    T.StructField("stock_ticker", T.StringType(), True), T.StructField("source_file", T.StringType(), False)])
REQUIRED = set(ARTICLE_COLUMNS[:7])

def read_articles(spark, path):
    if not Path(path).exists(): raise FileNotFoundError(f"Article CSV not found: {path}")
    # Inspect header before supplying an all-string source schema. This keeps
    # optional/new fields while ensuring missing required names fail clearly.
    header_df = spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(path).limit(0)
    source_columns=header_df.columns
    missing = REQUIRED - set(source_columns)
    if missing: raise ValueError(f"Article CSV missing required columns: {sorted(missing)}")
    source_schema=T.StructType([T.StructField(c,T.StringType(),True) for c in source_columns])
    df = spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(path,schema=source_schema)
    digest=F.sha2(F.concat_ws("\u001f", *[F.coalesce(F.col(c),F.lit("<NULL>")) for c in df.columns]),256)
    df = df.withColumn("source_file", F.lit(Path(path).name)).withColumn("source_record_id", digest)
    return df

def read_metadata(spark, path):
    if not Path(path).exists(): raise FileNotFoundError(f"Company metadata JSON not found: {path}")
    # Spark reads the raw file; JSON object keys are then flattened to one row per company.
    raw = spark.read.text(path).collect()
    raw_json = "\n".join(r.value for r in raw)
    # Keep flattening in Spark SQL instead of creating a Python-backed DataFrame.
    value_type=T.StructType([
        T.StructField("founded_year",T.IntegerType()),T.StructField("headquarters",T.StringType()),
        T.StructField("employee_count",T.IntegerType()),T.StructField("industry",T.StringType()),
        T.StructField("is_public",T.BooleanType()),T.StructField("stock_ticker",T.StringType())])
    map_type=T.MapType(T.StringType(),value_type)
    parsed=spark.range(1).select(F.from_json(F.lit(raw_json),map_type).alias("companies"))
    return parsed.select(F.explode("companies").alias("company_name","metadata")).select(
        "company_name",F.col("metadata.founded_year").alias("founded_year"),
        F.col("metadata.headquarters").alias("headquarters"),F.col("metadata.employee_count").alias("employee_count"),
        F.col("metadata.industry").alias("industry"),F.col("metadata.is_public").alias("is_public"),
        F.col("metadata.stock_ticker").alias("stock_ticker"),F.lit(Path(path).name).alias("source_file"))

