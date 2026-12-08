"""Single entry point: python -m techpulse.main [--input-dir ... --output-dir ...]."""
import argparse, logging
from pathlib import Path
from datetime import datetime
from techpulse.config import PipelineConfig
from techpulse.bronze.ingestion import read_articles, read_metadata
from techpulse.silver.cleaning import clean_articles
from techpulse.silver.validation import quality_issues, unmatched_companies, validate_references, validate_ai_schema
from techpulse.gold.models import AI_COLUMNS
from techpulse.gold.models import build_gold
from techpulse.gold.exports import export_all

def configure_logging(log_dir):
    """Create a unique timestamped log file and also log to the console."""
    path=Path(log_dir); path.mkdir(parents=True,exist_ok=True)
    root=logging.getLogger(); root.setLevel(logging.INFO)
    for handler in list(root.handlers):
        if getattr(handler,"_techpulse_file",False):
            root.removeHandler(handler); handler.close()
    log_path=path/f"techpulse_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}.log"
    file_handler=logging.FileHandler(log_path,encoding="utf-8")
    file_handler._techpulse_file=True
    file_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    root.addHandler(file_handler)
    if not any(getattr(h,"_techpulse_console",False) for h in root.handlers):
        console=logging.StreamHandler(); console._techpulse_console=True
        console.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s")); root.addHandler(console)
    return log_path

def run_pipeline(spark, config=None):
    cfg=config or PipelineConfig(); log_path=configure_logging(cfg.log_dir); log=logging.getLogger("techpulse")
    log.info("pipeline log file=%s",log_path)
    raw=read_articles(spark,cfg.articles_path); metadata=read_metadata(spark,cfg.metadata_path)
    log.info("bronze article rows=%d metadata companies=%d",raw.count(),metadata.count())
    bronze_outputs={"tech_news_bronze":raw,"company_metadata_bronze":metadata}
    export_all(bronze_outputs,cfg.bronze_dir)
    silver_clean=clean_articles(raw,cfg.ambiguous_numeric_dates)
    from techpulse.silver.enrichment import enrich_articles
    silver=enrich_articles(silver_clean,metadata)
    export_all({"articles_silver":silver},cfg.silver_dir)
    dim,articles,fact,ai=build_gold(silver_clean,metadata,enriched_articles=silver)
    validate_references(articles,fact,dim)
    validate_ai_schema(ai,AI_COLUMNS)
    for status, count in silver.groupBy("revenue_parse_status").count().collect(): log.info("revenue status %s=%d",status,count)
    for status, count in silver.groupBy("date_parse_status").count().collect(): log.info("date status %s=%d",status,count)
    for status, count in articles.groupBy("company_match_status").count().collect(): log.info("company match %s=%d",status,count)
    audits={"data_quality_issues":quality_issues(articles),"unmatched_companies":unmatched_companies(articles)}
    model_addons={"dim_company":dim,"articles_enriched":articles,"fact_arr_observation":fact}
    final_output={"ai_articles_enriched":ai}
    for name,df in {**model_addons,**final_output,**audits}.items(): log.info("%s rows=%d",name,df.count())
    exported=export_all(model_addons,cfg.model_dir)
    exported.update(export_all(final_output,cfg.output_dir))
    exported.update(export_all(audits,cfg.quality_dir))
    # Migrate legacy add-on and audit files from output/ on reruns.
    for name in [*model_addons,*audits]:
        legacy=Path(cfg.output_dir)/(name+".csv")
        if legacy.exists(): legacy.unlink()
    return exported

def main():
    p=argparse.ArgumentParser(); p.add_argument("--input-dir",default="data/input"); p.add_argument("--bronze-dir",default="data/processing/bronze"); p.add_argument("--silver-dir",default="data/processing/silver"); p.add_argument("--output-dir",default="data/output"); p.add_argument("--model-dir",default="data/processing/gold"); p.add_argument("--quality-dir",default="data/quality/reports"); p.add_argument("--log-dir",default="data/quality/logs"); p.add_argument("--ambiguous-numeric-dates",choices=["flag","month_first","day_first"],default="flag"); args=p.parse_args()
    from pyspark.sql import SparkSession
    spark=SparkSession.builder.appName("TechPulseAnalytics").getOrCreate()
    run_pipeline(spark,PipelineConfig(input_dir=args.input_dir,bronze_dir=args.bronze_dir,silver_dir=args.silver_dir,output_dir=args.output_dir,model_dir=args.model_dir,quality_dir=args.quality_dir,log_dir=args.log_dir,ambiguous_numeric_dates=args.ambiguous_numeric_dates))
    spark.stop()
if __name__=="__main__": main()

