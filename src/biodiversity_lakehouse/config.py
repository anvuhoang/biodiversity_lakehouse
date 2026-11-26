from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # S3 / MinIO
    s3_endpoint: str = "http://localhost:9000"
    minio_root_user: str = "minioadmin"
    minio_root_password: str = "minioadmin"
    warehouse_bucket: str = "warehouse"
    raw_bucket: str = "raw"

    # Spark (local mode): heap nhỏ + nhiều luồng sẽ gây OutOfMemory khi đọc Parquet của GBIF
    spark_driver_memory: str = "4g"
    spark_cores: int = 4

    # GBIF
    gbif_snapshot: str = "2025-01-01"
    gbif_country: str = "VN"
    gbif_limit: int = 0

    @property
    def warehouse_path(self) -> str:
        return f"s3a://{self.warehouse_bucket}/"

    @property
    def gbif_source_path(self) -> str:
        # GBIF public dataset trên AWS Open Data (truy cập ẩn danh)
        return (
            f"s3a://gbif-open-data-us-east-1/occurrence/{self.gbif_snapshot}/occurrence.parquet/"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
