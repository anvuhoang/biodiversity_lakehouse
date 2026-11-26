# Kiến trúc

```
GBIF snapshot (S3 open data) ─┐
iNaturalist open data ────────┤
IUCN Red List API ────────────┼→ Bronze → Silver → Gold → serving → dashboard/API
Khí hậu (WorldClim/ERA5) ─────┘
```

| Lớp | Nội dung | Trạng thái |
|---|---|---|
| Bronze | Dữ liệu gốc + metadata ingest (`_snapshot`, `_ingested_at`) | ✅ GBIF |
| Silver | Chuẩn hóa taxonomy, validate tọa độ, dedup, gắn H3 | ⬜ tuần 4 |
| Gold | dbt: fact_observation, dim_species/location/time, marts | ⬜ tuần 5 |
| Serving | PostGIS hoặc BigQuery + dashboard | ⬜ tuần 8 |

## Quyết định thiết kế
- **Iceberg (Hadoop catalog) trên MinIO**: chạy local không cần metastore; chuyển S3/GCS ở tuần 9
  chỉ đổi endpoint và catalog.
- **Airflow (LocalExecutor + Postgres)**: chọn vì phổ biến nhất trong tin tuyển dụng Data Engineer.
  Logic xử lý nằm ở `src/`, DAG ở `dags/` chỉ gọi hàm, nên dễ đổi orchestrator.
- **Spark `local[*]` trong task Airflow** giai đoạn đầu; thêm spark-master/worker khi scale.
- **Bronze idempotent**: ghi theo partition `_snapshot`, chạy lại không nhân đôi dữ liệu.
- **Phát triển trên subset** (`GBIF_COUNTRY=VN`, `GBIF_LIMIT`), chỉ mở rộng toàn cầu ở tuần 6.

## Câu hỏi nghiệp vụ
1. Số loài quan sát theo vùng và thời gian ở Việt Nam / Đông Nam Á?
2. Loài nguy cấp (IUCN) tập trung ở đâu?
3. Khí hậu ảnh hưởng thế nào đến mùa quan sát của chim di cư?
4. Chất lượng dữ liệu theo nguồn đóng góp (thiếu tọa độ, sai ngày, trùng lặp)?
