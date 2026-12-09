from techpulse.silver.cleaning import parse_revenue, parse_date

def test_revenue_units_currencies_and_rounding():
    assert parse_revenue("$5.2B")[0:2] == (5200000000,"VALID")
    assert parse_revenue("500M USD")[0] == 500000000
    assert parse_revenue("€1,000")[0] == 1100
    assert parse_revenue("£100")[0] == 127
    assert parse_revenue("¥150")[0] == 1
    assert parse_revenue("$10M - $20M")[0] == 15000000
    assert parse_revenue("$1.5")[0] == 2

def test_revenue_null_disclosed_invalid_and_currency():
    assert parse_revenue("")[1] == "MISSING"
    assert parse_revenue("N/A")[1] == "MISSING"
    assert parse_revenue("Not disclosed")[1] == "UNDISCLOSED"
    assert parse_revenue("nonsense")[1] == "INVALID"
    assert parse_revenue("CHF 200")[1] == "UNSUPPORTED_CURRENCY"

def test_date_formats_and_ambiguity():
    assert parse_date("2023-03-02")[0] == "2023-03-02"
    assert parse_date("02/23/2023")[0] == "2023-02-23"
    assert parse_date("23-02-2023")[0] == "2023-02-23"
    assert parse_date("21 Feb 2020")[0] == "2020-02-21"
    assert parse_date("October 19, 2022")[0] == "2022-10-19"
    assert parse_date("2023-02-03T12:00:00Z")[0] == "2023-02-03"
    assert parse_date("04/05/2023")[1] == "AMBIGUOUS"
    assert parse_date("",)[1] == "MISSING"
    assert parse_date("2023-02-30")[1] == "INVALID"




def test_revenue_rejects_conflicts_negative_and_extra_range_endpoints():
    assert parse_revenue("$100 EUR")[1] == "INVALID"
    assert parse_revenue("-$100")[1] == "INVALID"
    assert parse_revenue("$1 - $2 - $3")[1] == "INVALID"
    assert parse_revenue("$1 TO $3")[0:2] == (2, "VALID")


def test_numeric_date_conventions_and_offset_timestamp():
    assert parse_date("04/05/2023", "month_first")[0] == "2023-04-05"
    assert parse_date("04/05/2023", "day_first")[0] == "2023-05-04"
    assert parse_date("2023-02-03T23:00:00-05:00")[0] == "2023-02-03"


def test_clean_articles_keeps_raw_values_and_adds_parsed_fields(spark):
    from techpulse.silver.cleaning import clean_articles

    columns = ["article_id", "title", "company_name", "published_date", "category", "revenue", "summary", "url"]
    rows = [
        ("A1", "AI launch", "OpenAI", "2023-02-23", "Artificial Intelligence", "$5.2B", "summary", "url"),
        ("A2", "SaaS launch", "Unknown", "04/05/2023", "SaaS", "N/A", "summary", "url"),
        ("A3", "Retail release", "Example", "2023-01-01", "Retail", "$5M", "summary", "url"),
    ]
    cleaned = clean_articles(spark.createDataFrame(rows, columns)).orderBy("article_id").collect()

    assert cleaned[0].raw_revenue == "$5.2B"
    assert cleaned[0].raw_published_date == "2023-02-23"
    assert (cleaned[0].arr_usd, cleaned[0].revenue_parse_status) == (5200000000, "VALID")
    assert str(cleaned[0].published_date) == "2023-02-23"
    assert (cleaned[0].published_year, cleaned[0].published_quarter, cleaned[0].published_month) == (2023, 1, 2)
    assert (cleaned[0].category_raw, cleaned[0].category) == ("Artificial Intelligence", "AI_ML")
    assert cleaned[1].revenue_parse_status == "MISSING"
    assert cleaned[1].date_parse_status == "AMBIGUOUS"
    assert cleaned[1].published_date is None
    assert cleaned[1].category == "SOFTWARE"
    assert cleaned[2].category == "Retail"