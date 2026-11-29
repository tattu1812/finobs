# Trino của FinObs: image gốc + catalog Iceberg nằm sẵn trong image. Build context: gốc repo.
# Không bind mount file catalog từ host: khi Docker Desktop khởi động trước distro WSL, mount
# file đơn lẻ báo "not a directory" và container không lên lại được (sự cố 26/11/2026).
FROM trinodb/trino:477

COPY infra/configs/trino/catalog/iceberg.properties /etc/trino/catalog/iceberg.properties
