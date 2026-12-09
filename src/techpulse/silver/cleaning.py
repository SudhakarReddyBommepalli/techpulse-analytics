"""Deterministic, auditable parsing helpers and Spark transformations."""
import re
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from datetime import datetime, date
from pyspark.sql import functions as F, types as T

_CURRENCIES = {"$": ("USD", Decimal("1")), "USD": ("USD", Decimal("1")), "€": ("EUR", Decimal("1.1")), "EUR": ("EUR", Decimal("1.1")), "£": ("GBP", Decimal("1.27")), "GBP": ("GBP", Decimal("1.27")), "¥": ("JPY", Decimal(1)/Decimal(150)), "JPY": ("JPY", Decimal(1)/Decimal(150))}
_SCALE = {"k": Decimal(1000), "thousand": Decimal(1000), "m": Decimal(1000000), "million": Decimal(1000000), "b": Decimal(1000000000), "billion": Decimal(1000000000)}

def parse_revenue(value):
    raw = "" if value is None else str(value).strip()
    upper = raw.upper()
    if not raw: return (None, "MISSING", "blank revenue")
    if upper in {"N/A", "NA", "NULL", "NONE"}: return (None, "MISSING", "source marks revenue unavailable")
    if "DISCLOSED" in upper or upper in {"UNDISCLOSED", "UNKNOWN"}: return (None, "UNDISCLOSED", "source marks revenue undisclosed")
    # Currency may be leading symbol or trailing ISO code. Reject unknown ISO currencies.
    codes = re.findall(r"\b([A-Z]{3})\b", upper)
    symbols = [s for s in ("$", "€", "£", "¥") if s in raw]
    currencies = set(codes + [{"$":"USD", "€":"EUR", "£":"GBP", "¥":"JPY"}[s] for s in symbols])
    unsupported = currencies - set(_CURRENCIES)
    if unsupported: return (None, "UNSUPPORTED_CURRENCY", f"unsupported currency: {','.join(sorted(unsupported))}")
    if len(currencies) > 1: return (None, "INVALID", "conflicting currency markers")
    currency = next(iter(currencies), "USD")
    factor = _CURRENCIES[currency][1]
    text = upper
    for s in ("$", "€", "£", "¥"): text = text.replace(s, "")
    text = re.sub(r"\b(?:USD|EUR|GBP|JPY)\b", "", text)
    pieces = re.split(r"\s*(?:-|–|—|TO)\s*", text)
    if len(pieces) > 2: return (None, "INVALID", "revenue range has more than two endpoints")
    def endpoint(piece):
        p = piece.strip().replace(",", "")
        m = re.fullmatch(r"([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*(K|THOUSAND|M|MILLION|B|BILLION)?", p)
        if not m: raise ValueError("unrecognized numeric revenue")
        return Decimal(m.group(1)) * _SCALE.get((m.group(2) or "").lower(), Decimal(1))
    try:
        vals = [endpoint(p) for p in pieces]
        if any(v < 0 for v in vals): return (None, "INVALID", "negative revenue")
        amount = sum(vals) / Decimal(len(vals)) * factor
        return (int(amount.quantize(Decimal("1"), rounding=ROUND_HALF_UP)), "VALID", None)
    except (ValueError, InvalidOperation): return (None, "INVALID", "unrecognized revenue format")

_REVENUE_SCHEMA = T.StructType([T.StructField("arr_usd", T.LongType()), T.StructField("revenue_status", T.StringType()), T.StructField("revenue_reason", T.StringType())])
def _parse_rev_udf(v): return parse_revenue(v)

def parse_date(value, ambiguous_numeric_dates="flag"):
    raw = "" if value is None else str(value).strip()
    if not raw: return (None, "MISSING", "blank date")
    formats = ["%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S", "%B %d, %Y", "%b %d, %Y", "%d %b %Y", "%d %B %Y"]
    for fmt in formats:
        try: return (datetime.strptime(raw, fmt).date().isoformat(), "VALID", None)
        except ValueError: pass
    m = re.fullmatch(r"(\d{1,2})[/-](\d{1,2})[/-](\d{4})", raw)
    if m:
        a,b,y=map(int,m.groups())
        if a>12: day,month=a,b
        elif b>12: month,day=a,b
        elif ambiguous_numeric_dates == "month_first": month,day=a,b
        elif ambiguous_numeric_dates == "day_first": day,month=a,b
        else: return (None,"AMBIGUOUS","numeric date has both day/month values <= 12")
        try: return (datetime(y,month,day).date().isoformat(),"VALID",None)
        except ValueError: return (None,"INVALID","date is not calendar-valid")
    # ISO timestamps with offsets or fractional seconds.
    try: return (datetime.fromisoformat(raw.replace("Z", "+00:00")).date().isoformat(), "VALID", None)
    except ValueError: return (None,"INVALID","unrecognized date format")

_DATE_SCHEMA = T.StructType([T.StructField("published_date", T.DateType()), T.StructField("date_status", T.StringType()), T.StructField("date_reason", T.StringType())])
def clean_articles(df, ambiguous_numeric_dates="flag"):
    rev=F.udf(_parse_rev_udf, _REVENUE_SCHEMA)(F.col("revenue"))
    def parse_date_for_spark(value):
        parsed,status,reason=parse_date(value,ambiguous_numeric_dates)
        return (date.fromisoformat(parsed) if parsed else None,status,reason)
    date_udf=F.udf(parse_date_for_spark, _DATE_SCHEMA)
    df=df.withColumn("raw_revenue",F.col("revenue")).withColumn("raw_published_date",F.col("published_date"))
    df=df.withColumn("_rev",rev).withColumn("arr_usd",F.col("_rev.arr_usd")).withColumn("revenue_parse_status",F.col("_rev.revenue_status")).withColumn("revenue_reason",F.col("_rev.revenue_reason")).drop("_rev")
    df=df.withColumn("_date",date_udf(F.col("published_date"))).withColumn("published_date",F.col("_date.published_date")).withColumn("date_parse_status",F.col("_date.date_status")).withColumn("date_reason",F.col("_date.date_reason")).drop("_date")
    df=df.withColumn("category_raw",F.col("category"))
    cat=F.lower(F.trim(F.col("category")))
    df=df.withColumn("category",F.when(cat.rlike(r"(^|[^a-z])ai([^a-z]|$)|artificial intelligence|machine learning"),"AI_ML").when(cat.rlike("cloud"),"CLOUD_COMPUTING").when(cat.rlike("fintech|financial technology|finance"),"FINTECH").when(cat.rlike("cyber|infosec|security"),"CYBERSECURITY").when(cat.rlike("analytics|big data"),"DATA_ANALYTICS").when(cat.rlike("saas|software"),"SOFTWARE").otherwise(F.when(F.trim(F.col("category"))=="",None).otherwise(F.trim(F.col("category")))))
    return df.withColumn("published_year",F.year("published_date")).withColumn("published_quarter",F.quarter("published_date")).withColumn("published_month",F.month("published_date"))

