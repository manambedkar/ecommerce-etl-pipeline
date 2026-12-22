from datetime import datetime, timedelta

from airflow.decorators import dag, task

import maintenance_lib as lib


@dag(
    dag_id="orders_maintenance",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": lib.alert,
    },
    tags=["orders", "lakehouse"],
)
def orders_maintenance():
    @task
    def quality_checks():
        return lib.quality_checks()

    @task
    def compact_silver():
        return lib.compact_silver()

    @task
    def build_gold():
        return lib.build_gold()

    quality_checks() >> compact_silver() >> build_gold()


orders_maintenance()
