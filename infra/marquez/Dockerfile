# Marquez API của FinObs: file cấu hình nằm sẵn trong image. Build context: gốc repo.
# Không bind mount từ host: xem infra/trino/Dockerfile (sự cố 26/11/2026).
FROM marquezproject/marquez:0.50.0

COPY infra/configs/marquez/marquez.yml /usr/src/app/marquez.finobs.yml
