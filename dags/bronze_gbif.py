"""DAG Bronze: GBIF occurrence snapshot -> Iceberg (lake.bronze.gbif_occurrence)."""

from __future__ import annotations

import pendulum
from airflow.decorators import dag, task


@dag(
    dag_id="bronze_gbif",
    description="Ingest GBIF snapshot (lọc theo quốc gia) vào Iceberg Bronze",
    schedule=None,  # tuần 3: chuyển sang lịch hàng tháng theo snapshot
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["bronze", "gbif"],
)
def bronze_gbif():
    @task
    def ingest() -> dict:
        # Import trong task để DAG parse nhanh (không nạp Spark khi scheduler quét file)
        from biodiversity_lakehouse.config import get_settings
        from biodiversity_lakehouse.ingestion import gbif
        from biodiversity_lakehouse.spark import build_spark

        settings = get_settings()
        spark = build_spark("bronze_gbif_occurrence", settings)
        try:
            df = gbif.read_snapshot(spark, settings)
            rows = gbif.write_bronze(spark, df, settings.gbif_snapshot)
        finally:
            spark.stop()
        return {
            "table": gbif.BRONZE_TABLE,
            "snapshot": settings.gbif_snapshot,
            "country": settings.gbif_country,
            "rows": rows,
        }

    ingest()


bronze_gbif()
