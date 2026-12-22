import glob
import json
import os
import statistics
import time
from datetime import datetime, timezone

import duckdb

DATA = os.getenv("DATA_DIR", "/data")
SETTLE_SECONDS = int(os.getenv("SETTLE_SECONDS", "60"))
FRESHNESS_MINUTES = int(os.getenv("FRESHNESS_MINUTES", "120"))

SILVER_GLOB = f"{DATA}/silver/order_date=*/category=*/*.parquet"
COMPACT_DIR = f"{DATA}/silver_compacted"
COMPACT_GLOB = f"{COMPACT_DIR}/order_date=*/category=*/*.parquet"
GOLD_DIR = f"{DATA}/gold"
METRICS = f"{DATA}/metrics/compaction.jsonl"
ALERTS = f"{DATA}/alerts.log"


def settled_files():
    now = time.time()
    return sorted(f for f in glob.glob(SILVER_GLOB) if now - os.path.getmtime(f) > SETTLE_SECONDS)


def _silver_sql(files):
    quoted = ", ".join("'" + f.replace("'", "''") + "'" for f in files)
    return f"read_parquet([{quoted}], hive_partitioning=true)"


def _bench(con, source_sql, runs=3):
    q = f"SELECT category, count(*), sum(amount) FROM {source_sql} GROUP BY category"
    times = []
    for _ in range(runs):
        t = time.perf_counter()
        con.execute(q).fetchall()
        times.append(time.perf_counter() - t)
    return round(statistics.median(times), 4)


def quality_checks():
    files = settled_files()
    if not files:
        raise ValueError("no settled silver files found (is the stream running?)")
    con = duckdb.connect()
    con.execute(f"CREATE VIEW s AS SELECT * FROM {_silver_sql(files)}")
    rows, distinct = con.execute("SELECT count(*), count(DISTINCT order_id) FROM s").fetchone()
    bad_amount = con.execute("SELECT count(*) FROM s WHERE amount IS NULL OR amount <= 0").fetchone()[0]
    nulls = con.execute(
        "SELECT count(*) FROM s WHERE order_id IS NULL OR user_id IS NULL "
        "OR category IS NULL OR event_time IS NULL").fetchone()[0]
    latest = con.execute("SELECT max(event_time) FROM s").fetchone()[0]
    age_min = (datetime.now(timezone.utc).replace(tzinfo=None) - latest).total_seconds() / 60

    result = {"rows": rows, "duplicates": rows - distinct, "bad_amounts": bad_amount,
              "null_required": nulls, "freshness_minutes": round(age_min, 1)}
    problems = []
    if rows - distinct:
        problems.append(f"{rows - distinct} duplicate order_ids")
    if bad_amount:
        problems.append(f"{bad_amount} non-positive/null amounts")
    if nulls:
        problems.append(f"{nulls} rows with null required fields")
    if age_min > FRESHNESS_MINUTES:
        problems.append(f"data is stale: newest event is {age_min:.0f} min old")
    if problems:
        raise ValueError("quality check failed: " + "; ".join(problems))
    return result


def compact_silver():
    files = settled_files()
    if not files:
        raise ValueError("nothing to compact")
    con = duckdb.connect()
    src = _silver_sql(files)
    before_s = _bench(con, src)
    con.execute(f"""
        COPY (SELECT order_id, user_id, amount, event_time, order_date, category
              FROM {src})
        TO '{COMPACT_DIR}' (FORMAT parquet, PARTITION_BY (order_date, category),
                            OVERWRITE_OR_IGNORE true)
    """)
    after_files = glob.glob(COMPACT_GLOB)
    after_s = _bench(con, f"read_parquet('{COMPACT_GLOB}', hive_partitioning=true)")
    rec = {"ts": datetime.now(timezone.utc).isoformat(),
           "files_before": len(files), "files_after": len(after_files),
           "query_s_before": before_s, "query_s_after": after_s}
    os.makedirs(os.path.dirname(METRICS), exist_ok=True)
    with open(METRICS, "a") as f:
        f.write(json.dumps(rec) + "\n")
    return rec


def build_gold():
    if not glob.glob(COMPACT_GLOB):
        raise ValueError("silver_compacted is empty; run compaction first")
    con = duckdb.connect()
    con.execute(f"CREATE VIEW s AS SELECT * FROM read_parquet('{COMPACT_GLOB}', hive_partitioning=true)")
    views = {
        "rev_by_category": """SELECT category, count(*) AS orders, round(sum(amount),2) AS revenue,
                              round(avg(amount),2) AS avg_order FROM s GROUP BY 1 ORDER BY revenue DESC""",
        "rev_by_hour": """SELECT date_trunc('hour', event_time) AS hour, count(*) AS orders,
                          round(sum(amount),2) AS revenue FROM s GROUP BY 1 ORDER BY 1""",
        "rev_by_day_category": """SELECT order_date, category, count(*) AS orders,
                                  round(sum(amount),2) AS revenue FROM s GROUP BY 1,2 ORDER BY 1, revenue DESC""",
    }
    os.makedirs(GOLD_DIR, exist_ok=True)
    out = {}
    for name, sql in views.items():
        con.execute(f"COPY ({sql}) TO '{GOLD_DIR}/{name}.parquet' (FORMAT parquet)")
        out[name] = con.execute(f"SELECT count(*) FROM '{GOLD_DIR}/{name}.parquet'").fetchone()[0]
    return out


def alert(context):
    ti = context.get("task_instance")
    line = (f"{datetime.now(timezone.utc).isoformat()} FAILED dag={ti.dag_id} "
            f"task={ti.task_id} try={ti.try_number} error={context.get('exception')}\n")
    os.makedirs(DATA, exist_ok=True)
    with open(ALERTS, "a") as f:
        f.write(line)
    print("ALERT:", line)
