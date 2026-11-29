# Alertmanager của FinObs: entrypoint sinh cấu hình từ biến môi trường, nằm sẵn trong image.
# Build context: gốc repo. Không bind mount từ host: xem infra/trino/Dockerfile (sự cố 26/11/2026).
FROM prom/alertmanager:v0.28.1

COPY infra/configs/alertmanager/entrypoint.sh /etc/alertmanager/entrypoint.sh
