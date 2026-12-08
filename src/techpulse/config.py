"""Small, explicit pipeline configuration shared by local and Databricks runs."""
from dataclasses import dataclass
from pathlib import Path
from typing import Union

PathLike = Union[str, Path]

@dataclass(frozen=True)
class PipelineConfig:
    input_dir: PathLike = "data/input"
    bronze_dir: PathLike = "data/processing/bronze"
    silver_dir: PathLike = "data/processing/silver"
    output_dir: PathLike = "data/output"
    model_dir: PathLike = "data/processing/gold"
    quality_dir: PathLike = "data/quality/reports"
    log_dir: PathLike = "data/quality/logs"
    articles_filename: str = "tech_news.csv"
    metadata_filename: str = "company_metadata.json"
    ambiguous_numeric_dates: str = "flag"  # flag | month_first | day_first

    @property
    def articles_path(self): return str(Path(self.input_dir) / self.articles_filename)
    @property
    def metadata_path(self): return str(Path(self.input_dir) / self.metadata_filename)

