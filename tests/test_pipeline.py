import csv
import json
import logging

from techpulse.config import PipelineConfig
from techpulse.main import run_pipeline


def test_run_pipeline_writes_layer_outputs_reports_and_only_final_output(spark, tmp_path):
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    with (input_dir / "tech_news.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["article_id", "title", "company_name", "published_date", "category", "revenue", "summary", "url", "author", "word_count"])
        writer.writerow(["A1", "AI growth", "OpenAI", "2023-03-01", "AI/ML", "$60000000", "summary", "url", "author", "10"])
        writer.writerow(["A2", "Unknown story", "Unknown Co", "04/05/2023", "SaaS", "N/A", "summary", "url", "author", "10"])
    (input_dir / "company_metadata.json").write_text(json.dumps({
        "OpenAI": {"founded_year": 2015, "headquarters": "San Francisco", "employee_count": 1000, "industry": "AI/ML", "is_public": False, "stock_ticker": None},
    }), encoding="utf-8")

    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "dim_company.csv").write_text("stale", encoding="utf-8")
    config = PipelineConfig(
        input_dir=input_dir,
        bronze_dir=tmp_path / "processing" / "bronze",
        silver_dir=tmp_path / "processing" / "silver",
        model_dir=tmp_path / "processing" / "gold",
        output_dir=output_dir,
        quality_dir=tmp_path / "quality" / "reports",
        log_dir=tmp_path / "quality" / "logs",
    )

    try:
        result = run_pipeline(spark, config)
    finally:
        root = logging.getLogger()
        for handler in list(root.handlers):
            if getattr(handler, "_techpulse_file", False):
                root.removeHandler(handler)
                handler.close()

    assert set(result) == {
        "dim_company", "articles_enriched", "fact_arr_observation",
        "ai_articles_enriched", "data_quality_issues", "unmatched_companies",
    }
    assert {path.name for path in output_dir.iterdir()} == {"ai_articles_enriched.csv"}
    assert (tmp_path / "processing" / "bronze" / "tech_news_bronze.csv").exists()
    assert (tmp_path / "processing" / "bronze" / "company_metadata_bronze.csv").exists()
    assert (tmp_path / "processing" / "silver" / "articles_silver.csv").exists()
    assert {path.name for path in (tmp_path / "processing" / "gold").iterdir()} == {
        "dim_company.csv", "articles_enriched.csv", "fact_arr_observation.csv",
    }
    assert {path.name for path in (tmp_path / "quality" / "reports").iterdir()} == {
        "data_quality_issues.csv", "unmatched_companies.csv",
    }
    ai_text = (output_dir / "ai_articles_enriched.csv").read_text(encoding="utf-8-sig")
    assert "A1" in ai_text
    assert "A2" not in ai_text
    assert len(list((tmp_path / "quality" / "logs").glob("techpulse_*.log"))) == 1