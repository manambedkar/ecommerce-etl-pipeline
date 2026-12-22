import json
import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "streaming"))
from transforms import parse_and_validate  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


GOOD = {"order_id": "a1", "user_id": "U00001", "category": "home",
        "amount": 10.5, "timestamp": "2026-12-20T04:50:06.478592+00:00"}


def run(spark, payloads):
    df = spark.createDataFrame([(str(i), p) for i, p in enumerate(payloads)],
                               ["key", "value"])
    return {r.key: r for r in parse_and_validate(df).collect()}


def test_valid_record_passes(spark):
    r = run(spark, [json.dumps(GOOD)])["0"]
    assert r.reason is None
    assert r.amount == 10.5
    assert str(r.order_date) == "2026-12-20"


def test_rejections(spark):
    cases = [
        json.dumps(GOOD)[:20],
        json.dumps({**GOOD, "category": None}),
        json.dumps({k: v for k, v in GOOD.items() if k != "order_id"}),
        json.dumps({**GOOD, "amount": "N/A"}),
        json.dumps({**GOOD, "amount": -5.0}),
        json.dumps({**GOOD, "timestamp": "not-a-date"}),
    ]
    out = run(spark, cases)
    assert [out[str(i)].reason for i in range(6)] == [
        "parse_error", "missing_field", "missing_field",
        "bad_amount", "bad_amount", "bad_timestamp"]


def test_integer_amount_is_accepted(spark):
    r = run(spark, [json.dumps({**GOOD, "amount": 158})])["0"]
    assert r.reason is None and r.amount == 158.0
