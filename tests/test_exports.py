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

