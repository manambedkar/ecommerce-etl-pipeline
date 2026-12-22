import os
import duckdb

DATA = os.getenv("DATA_DIR", "/data")
con = duckdb.connect()

SILVER = f"{DATA}/silver/order_date=*/category=*/*.parquet"
BRONZE = f"{DATA}/bronze/ingest_date=*/*.parquet"

con.execute(f"CREATE VIEW silver AS SELECT * FROM read_parquet('{SILVER}', hive_partitioning=true)")


def show(title, sql):
    print(f"\n=== {title} ===")
    print(con.execute(sql).df().to_string(index=False))


try:
    con.execute(f"CREATE VIEW bronze AS SELECT * FROM read_parquet('{BRONZE}', hive_partitioning=true)")
    show("Funnel", """
        SELECT (SELECT count(*) FROM bronze) AS bronze_messages,
               (SELECT count(*) FROM silver) AS silver_orders,
               (SELECT count(*) FROM bronze) - (SELECT count(*) FROM silver) AS removed,
               round(100.0 * ((SELECT count(*) FROM bronze) - (SELECT count(*) FROM silver))
                     / (SELECT count(*) FROM bronze), 2) AS removed_pct
    """)
except duckdb.Error as e:
    print("bronze not readable yet:", e)

show("Duplicate check (should match)", """
    SELECT count(*) AS rows, count(DISTINCT order_id) AS distinct_orders FROM silver
""")

con.execute("""
    CREATE VIEW rev_by_category AS
    SELECT category, count(*) AS orders, round(sum(amount), 2) AS revenue,
           round(avg(amount), 2) AS avg_order
    FROM silver GROUP BY category ORDER BY revenue DESC
""")
con.execute("""
    CREATE VIEW rev_by_hour AS
    SELECT date_trunc('hour', event_time) AS hour, count(*) AS orders,
           round(sum(amount), 2) AS revenue
    FROM silver GROUP BY 1 ORDER BY 1
""")
con.execute("""
    CREATE VIEW rev_by_day_category AS
    SELECT order_date, category, count(*) AS orders, round(sum(amount), 2) AS revenue
    FROM silver GROUP BY 1, 2 ORDER BY 1, revenue DESC
""")

show("Revenue by category", "SELECT * FROM rev_by_category")
show("Revenue by hour (latest 8)", "SELECT * FROM (SELECT * FROM rev_by_hour ORDER BY hour DESC LIMIT 8) ORDER BY hour")

gold = f"{DATA}/gold"
os.makedirs(gold, exist_ok=True)
for name in ["rev_by_category", "rev_by_hour", "rev_by_day_category"]:
    con.execute(f"COPY {name} TO '{gold}/{name}.parquet' (FORMAT parquet)")
print(f"\nGold tables written to {gold}/")
