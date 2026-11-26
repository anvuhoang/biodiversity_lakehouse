from biodiversity_lakehouse.config import Settings
from biodiversity_lakehouse.ingestion.gbif import COLUMNS


def test_gbif_source_path_uses_snapshot():
    s = Settings(gbif_snapshot="2025-01-01")
    assert s.gbif_source_path == (
        "s3a://gbif-open-data-us-east-1/occurrence/2025-01-01/occurrence.parquet/"
    )


def test_warehouse_path():
    assert Settings(warehouse_bucket="wh").warehouse_path == "s3a://wh/"


def test_bronze_columns_have_key_fields():
    for col in ("gbifid", "species", "decimallatitude", "decimallongitude", "countrycode"):
        assert col in COLUMNS
