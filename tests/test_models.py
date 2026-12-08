from techpulse.gold.models import AI_COLUMNS, ARTICLE_COLUMNS, FACT_COLUMNS

def test_stable_output_contracts():
    assert AI_COLUMNS == ["article_id","title","company_name","published_date","category","arr_usd","summary","url","industry","founded_year","headquarters","employee_count","is_public","stock_ticker","company_age","company_size_category","embedding"]
    assert "raw_revenue" in ARTICLE_COLUMNS and "source_record_id" in ARTICLE_COLUMNS
    assert "arr_observation_id" in FACT_COLUMNS and "article_id" in FACT_COLUMNS

