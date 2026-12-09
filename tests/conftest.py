import pytest

@pytest.fixture
def sample_articles():
    return [
        {"article_id":"ART1","title":"AI scale","company_name":"AWS","published_date":"2023-02-23","category":"Artificial Intelligence","revenue":"£244,094,488","summary":"s","url":"u"},
        {"article_id":"ART2","title":"No ARR","company_name":"Unknown Co","published_date":"04/05/2023","category":"SaaS","revenue":"N/A","summary":"s","url":"u"},
    ]



@pytest.fixture(scope="session")
def spark():
    """Share a small local Spark session and bind workers to this interpreter."""
    import os
    import sys
    from pathlib import Path
    from pyspark.sql import SparkSession

    source_root = str(Path(__file__).resolve().parents[1] / "src")
    current_pythonpath = os.environ.get("PYTHONPATH", "")
    os.environ["PYTHONPATH"] = os.pathsep.join(filter(None, [source_root, current_pythonpath]))
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[1]")
        .appName("techpulse-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()