"""Airflow DAG for the batch lakehouse build.

This file is import-safe when Airflow is absent so the core project remains lightweight.
"""
from __future__ import annotations

from datetime import datetime

try:
    from airflow.decorators import dag, task

    @dag(
        dag_id="rideshare_emissions_monthly",
        schedule="0 6 3 * *",
        start_date=datetime(2025, 1, 1),
        catchup=False,
        tags=["rideshare", "emissions"],
    )
    def rideshare_emissions_monthly():
        @task
        def build() -> dict:
            from rideshare_emissions.pipeline import build_lakehouse

            return build_lakehouse()

        build()

    dag = rideshare_emissions_monthly()
except ImportError:
    dag = None

