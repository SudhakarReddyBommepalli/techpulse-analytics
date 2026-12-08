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

