# Prometheus của FinObs: cấu hình scrape và rule cảnh báo nằm trong image. Build context: gốc repo.
# Sửa rule trong infra/configs/prometheus/rules/ rồi chạy `make up` (có --build) để áp dụng.
# Không bind mount từ host: xem infra/trino/Dockerfile (sự cố 26/11/2026).
FROM prom/prometheus:v3.5.0

COPY infra/configs/prometheus/prometheus.yml /etc/prometheus/prometheus.yml
COPY infra/configs/prometheus/rules/ /etc/prometheus/rules/
