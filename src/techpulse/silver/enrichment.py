"""Conservative company matching and metadata enrichment."""
from pyspark.sql import functions as F

ALIASES={"AWS":"Amazon Web Services","Amazon Web Services (AWS)":"Amazon Web Services","DeepMind":"Google DeepMind","Google Deepmind":"Google DeepMind","Nvidia":"NVIDIA","NVIDIA Corporation":"NVIDIA","Open AI":"OpenAI","OpenAI Inc.":"OpenAI","Databricks Inc.":"Databricks","Data Robot":"DataRobot","Mongo DB":"MongoDB","CloudFlare":"Cloudflare","Meta AI Research":"Meta AI","Facebook AI Research":"Meta AI","Microsoft Azure":"Microsoft","Azure":"Microsoft","Amazon Web Services (AWS)":"Amazon Web Services","Palantir Technologies":"Palantir","Snowflake Inc.":"Snowflake","Stripe Inc.":"Stripe"}

def company_key(name): return "CMP-"+name.strip().lower().replace(" ","-") if name else None

def enrich_articles(articles, metadata, reference_year=2026):
    alias_expr=F.create_map(*[x for pair in ALIASES.items() for x in (F.lit(pair[0]),F.lit(pair[1]))])
    a=articles.withColumn("company_name_raw",F.col("company_name"))
    a=a.withColumn("_alias",alias_expr.getItem(F.col("company_name"))).withColumn("company_name",F.coalesce(F.col("_alias"),F.trim(F.col("company_name")))).drop("_alias")
    # Metadata source_file is preserved by Bronze and is not an article lineage
    # attribute; avoid duplicating the article's same-named source column.
    m=metadata.drop("source_file").withColumn("company_id",F.concat(F.lit("CMP-"),F.lower(F.regexp_replace(F.trim("company_name"),r"[^A-Za-z0-9]+","-"))))
    joined=a.join(m.withColumnRenamed("company_name","_metadata_company_name"),F.col("company_name")==F.col("_metadata_company_name"),"left")
    joined=joined.withColumn("company_match_status",F.when(F.col("company_id").isNull(),"UNMATCHED").when(F.col("company_name_raw")!=F.col("_metadata_company_name"),"ALIAS").otherwise("EXACT"))
    joined=joined.withColumn("company_age",F.when(F.col("founded_year").isNotNull() & (F.year("published_date")>=F.col("founded_year")),F.year("published_date")-F.col("founded_year")))
    joined=joined.withColumn("company_age_status",F.when(F.col("founded_year").isNull(),"MISSING_FOUNDED_YEAR").when(F.col("published_date").isNull(),"MISSING_PUBLICATION_DATE").when(F.year("published_date")<F.col("founded_year"),"INCONSISTENT_FOUNDED_YEAR").otherwise("VALID"))
    joined=joined.withColumn("company_size_category",F.when(F.col("employee_count").isNull(),None).when(F.col("employee_count")<10000,"Small").when(F.col("employee_count")<=30000,"Medium").otherwise("Large"))
    joined=joined.drop("_metadata_company_name")
    return joined.withColumn("article_id",F.coalesce(F.when(F.trim("article_id")!="",F.col("article_id")),F.concat(F.lit("ART-"),F.sha2(F.concat_ws("|","source_file","source_record_id"),256))))

def build_dimension(metadata):
    df=metadata.withColumn("company_id",F.concat(F.lit("CMP-"),F.lower(F.regexp_replace(F.trim("company_name"),r"[^A-Za-z0-9]+","-"))))
    return df.withColumn("company_size_category",F.when(F.col("employee_count").isNull(),None).when(F.col("employee_count")<10000,"Small").when(F.col("employee_count")<=30000,"Medium").otherwise("Large")).select("company_id","company_name","industry","founded_year","headquarters","employee_count","is_public","stock_ticker","company_size_category")

