from techpulse.bronze.ingestion import ARTICLE_COLUMNS, REQUIRED

def test_required_input_contract():
    assert REQUIRED == set(ARTICLE_COLUMNS[:7])

