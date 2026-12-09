from techpulse.gold.models import AI_COLUMNS
from techpulse.config import PipelineConfig
from techpulse.main import configure_logging
import logging

def test_ai_embedding_is_in_contract():
    assert AI_COLUMNS[-1] == "embedding"

def test_default_output_folders_separate_final_and_addons():
    config=PipelineConfig()
    assert str(config.bronze_dir)=="data/processing/bronze"
    assert str(config.silver_dir)=="data/processing/silver"
    assert str(config.output_dir)=="data/output"
    assert str(config.model_dir)=="data/processing/gold"
    assert str(config.quality_dir)=="data/quality/reports"
    assert str(config.log_dir)=="data/quality/logs"

def test_log_files_are_timestamped_per_run(tmp_path):
    first=configure_logging(tmp_path)
    second=configure_logging(tmp_path)
    assert first.name.startswith("techpulse_") and first.suffix==".log"
    assert second.name.startswith("techpulse_") and second.suffix==".log"
    assert first != second and first.exists() and second.exists()
    root=logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler,"_techpulse_file",False):
            root.removeHandler(handler); handler.close()




def test_export_csv_writes_single_file_and_replaces_previous_contents(spark, tmp_path):
    import csv
    from techpulse.gold.exports import export_csv

    path = tmp_path / "nested" / "articles.csv"
    first = spark.createDataFrame([("A1", 10), ("A2", None)], ["article_id", "arr_usd"])
    assert export_csv(first, path) == str(path)
    with path.open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.reader(handle))
    assert rows == [["article_id", "arr_usd"], ["A1", "10"], ["A2", ""]]

    replacement = spark.createDataFrame([("A3", 30)], ["article_id", "arr_usd"])
    export_csv(replacement, path)
    with path.open(encoding="utf-8-sig", newline="") as handle:
        assert list(csv.reader(handle)) == [["article_id", "arr_usd"], ["A3", "30"]]


def test_export_csv_writes_header_for_empty_data_and_export_all_names_files(spark, tmp_path):
    import csv
    from pyspark.sql.types import StructField, StructType, StringType
    from techpulse.gold.exports import export_all, export_csv

    empty = spark.createDataFrame([], StructType([StructField("article_id", StringType(), True)]))
    empty_path = tmp_path / "empty.csv"
    export_csv(empty, empty_path)
    with empty_path.open(encoding="utf-8-sig", newline="") as handle:
        assert list(csv.reader(handle)) == [["article_id"]]

    files = export_all({"one": spark.createDataFrame([(1,)], ["value"]), "two": empty}, tmp_path / "batch")
    assert set(files) == {"one", "two"}
    assert {path.name for path in (tmp_path / "batch").iterdir()} == {"one.csv", "two.csv"}