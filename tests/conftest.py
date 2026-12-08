import pytest

@pytest.fixture
def sample_articles():
    return [
        {"article_id":"ART1","title":"AI scale","company_name":"AWS","published_date":"2023-02-23","category":"Artificial Intelligence","revenue":"£244,094,488","summary":"s","url":"u"},
        {"article_id":"ART2","title":"No ARR","company_name":"Unknown Co","published_date":"04/05/2023","category":"SaaS","revenue":"N/A","summary":"s","url":"u"},
    ]

