"""Bronze ingestion: GBIF occurrence snapshot -> Iceberg.

Bronze giữ nguyên dữ liệu gốc (chỉ chọn cột cần thiết + thêm metadata ingest),
chưa làm sạch. Làm sạch nằm ở Silver.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..config import Settings

BRONZE_TABLE = "lake.bronze.gbif_occurrence"

# Cột GBIF dùng cho các câu hỏi nghiệp vụ (taxonomy, địa điểm, thời gian, nguồn, chất lượng)
COLUMNS = [
    "gbifid",
    "datasetkey",
    "occurrenceid",
    "kingdom",
    "phylum",
    "class",
    "order",
    "family",
    "genus",
    "species",
    "scientificname",
    "taxonkey",
    "specieskey",
    "taxonrank",
    "countrycode",
    "stateprovince",
    "decimallatitude",
    "decimallongitude",
    "coordinateuncertaintyinmeters",
    "eventdate",
    "year",
    "month",
    "day",
    "basisofrecord",
    "individualcount",
    "issue",
    "license",
    "institutioncode",
    "recordedby",
]


def read_snapshot(spark: SparkSession, settings: Settings) -> DataFrame:
    df = spark.read.parquet(settings.gbif_source_path)
    cols = [c for c in COLUMNS if c in df.columns]
    df = df.select(*cols).where(F.col("countrycode") == settings.gbif_country)
    if settings.gbif_limit > 0:
        df = df.limit(settings.gbif_limit)
    return df


def with_ingest_metadata(df: DataFrame, snapshot: str) -> DataFrame:
    return (
        df.withColumn("_snapshot", F.lit(snapshot))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit("gbif-open-data"))
    )


def write_bronze(spark: SparkSession, df: DataFrame, snapshot: str) -> int:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    out = with_ingest_metadata(df, snapshot)
    if spark.catalog.tableExists(BRONZE_TABLE):
        # Idempotent: ghi đè đúng snapshot, không nhân đôi khi chạy lại
        out.writeTo(BRONZE_TABLE).overwritePartitions()
    else:
        (
            out.writeTo(BRONZE_TABLE)
            .partitionedBy(F.col("_snapshot"), F.col("countrycode"))
            .create()
        )
    return spark.table(BRONZE_TABLE).where(F.col("_snapshot") == snapshot).count()
