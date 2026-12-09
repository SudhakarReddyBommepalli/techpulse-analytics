from techpulse.bronze.ingestion import ARTICLE_COLUMNS, REQUIRED

def test_required_input_contract():
    assert REQUIRED == set(ARTICLE_COLUMNS[:7])




def test_read_articles_validates_file_and_required_header(spark, tmp_path):
    import pytest
    from techpulse.bronze.ingestion import read_articles

    with pytest.raises(FileNotFoundError, match="Article CSV not found"):
        read_articles(spark, str(tmp_path / "missing.csv"))

    invalid = tmp_path / "invalid.csv"
    invalid.write_text("article_id,title\nA1,Only two fields\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Article CSV missing required columns"):
        read_articles(spark, str(invalid))


def test_read_articles_keeps_extra_columns_and_adds_deterministic_lineage(spark, tmp_path):
    import csv
    from techpulse.bronze.ingestion import read_articles

    path = tmp_path / "articles.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["article_id", "title", "company_name", "published_date", "category", "revenue", "summary", "extra"])
        writer.writerow(["A1", "Headline", "OpenAI", "2023-01-01", "AI", "$60M", "A, quoted summary", "kept"])
    row = read_articles(spark, str(path)).first()
    assert row.summary == "A, quoted summary"
    assert row.extra == "kept"
    assert row.source_file == "articles.csv"
    assert len(row.source_record_id) == 64


def test_read_metadata_flattens_json_company_map(spark, tmp_path):
    import json
    from techpulse.bronze.ingestion import read_metadata

    path = tmp_path / "company_metadata.json"
    path.write_text(json.dumps({
        "OpenAI": {"founded_year": 2015, "headquarters": "San Francisco", "employee_count": 1000, "industry": "AI/ML", "is_public": False, "stock_ticker": None},
        "Example Co": {"founded_year": 2000, "headquarters": "Boston", "employee_count": 20000, "industry": "Software", "is_public": True, "stock_ticker": "EX"},
    }), encoding="utf-8")
    rows = {row.company_name: row for row in read_metadata(spark, str(path)).collect()}
    assert set(rows) == {"OpenAI", "Example Co"}
    assert rows["OpenAI"].industry == "AI/ML"
    assert rows["OpenAI"].source_file == "company_metadata.json"
    assert rows["Example Co"].employee_count == 20000