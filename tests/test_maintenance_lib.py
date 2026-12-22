import os
import sys
import time
from datetime import datetime, timezone

import duckdb
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "orchestration", "dags"))


def make_silver(root, n_files=12, extra_sql=None):
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    part = root / "silver" / "order_date=2026-12-20" / "category=home"
    part.mkdir(parents=True)
    for i in range(n_files):
        f = part / f"part-{i}.parquet"
        duckdb.sql(f"""COPY (SELECT 'o{i}_' || j AS order_id, 'U1' AS user_id, 10.0 + j AS amount,
                        TIMESTAMP '{now}' AS event_time FROM range(5) t(j)) TO '{f}' (FORMAT parquet)""")
        old = time.time() - 600
        os.utime(f, (old, old))
    if extra_sql:
        f = part / "part-bad.parquet"
        duckdb.sql(f"COPY ({extra_sql}) TO '{f}' (FORMAT parquet)")
        os.utime(f, (time.time() - 600,) * 2)


@pytest.fixture
def lib(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    import importlib
    import maintenance_lib
    return importlib.reload(maintenance_lib)


def test_compaction_reduces_files_and_keeps_rows(tmp_path, lib):
    make_silver(tmp_path)
    assert lib.quality_checks()["duplicates"] == 0
    rec = lib.compact_silver()
    assert rec["files_before"] == 12 and rec["files_after"] == 1
    n = duckdb.connect().execute(f"SELECT count(*) FROM read_parquet('{lib.COMPACT_GLOB}')").fetchone()[0]
    assert n == 60


def test_gold_built_after_compaction(tmp_path, lib):
    make_silver(tmp_path)
    lib.compact_silver()
    assert lib.build_gold()["rev_by_category"] == 1


def test_quality_check_catches_duplicates_and_bad_amounts(tmp_path, lib):
    bad = ("SELECT 'o0_0' AS order_id, 'U1' AS user_id, -1.0 AS amount, "
           "TIMESTAMP '2026-12-20 04:00:00' AS event_time")
    make_silver(tmp_path, extra_sql=bad)
    with pytest.raises(ValueError, match="duplicate.*non-positive|non-positive.*duplicate"):
        lib.quality_checks()


def test_unsettled_files_are_ignored(tmp_path, lib):
    make_silver(tmp_path, n_files=2)
    fresh = tmp_path / "silver" / "order_date=2026-12-20" / "category=home" / "part-new.parquet"
    duckdb.sql(f"COPY (SELECT 'x' AS order_id, 'U' AS user_id, 1.0 AS amount, now() AS event_time) TO '{fresh}' (FORMAT parquet)")
    assert len(lib.settled_files()) == 2
