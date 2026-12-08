# Bàn giao Sprint 7–9

- [x] Review và đưa bản sửa replay `8384797` vào nhánh thí nghiệm. [PR thí nghiệm](https://github.com/tattu1812/finobs/pull/36)
- [ ] Hai commit sau `8384797` có báo cáo trên snapshot Bronze 07/12 và đổi quy tắc cấp mã tổng hợp theo nguồn. Giữ riêng ở PR #35 để review thay đổi workload và xác minh số đo trước khi dùng chung với benchmark fixture. [PR scalability](https://github.com/tattu1812/finobs/pull/35)
- [x] Avg@5, BARO/RCD giản lược, hybrid và kiểm thử API. [Định nghĩa và cách dùng](../sprint8/metrics.md)
- [ ] Đánh giá BARO/RCD/hybrid trên đúng 44 sự cố và 9 ca khó của capture. [Kết quả fixture và số đã có](../sprint8/results.md)
- [x] Agent thật ghi `not_run`. [Phép đo còn thiếu](pending-validation.md)
- [x] Bảng Sprint 8, CSV/JSON và `make sprint8-results`. [Kết quả](../sprint8/results.md)
- [x] Báo cáo IEEEtran 23 trang, gồm 12 trang phụ lục kịch bản. [PDF](../report/finobs-final-report.pdf) · [Tái lập](../report/README.md)
- [x] 29 slide PowerPoint, ghi chú 30 phút và hiệu ứng bấm để hiện trên 11 slide. [Deck cuối kỳ](../slides/finobs-final-presentation.pptx)
- [x] Demo replay, cảnh báo C1, hybrid RCA và API. [Kịch bản](demo-script.md)
- [x] README dựng stack, lệnh tái lập và changelog. [README](../../README.md) · [Changelog](../../CHANGELOG.md)
- [x] Ma trận FR/NFR. [Trạng thái nghiệm thu](requirements-status.md)
- [x] Danh sách đầu vào và phép đo còn thiếu. [Nhật ký](pending-validation.md)
- [x] Kiểm thử cục bộ 278 ca, trong đó 14 ca yêu cầu môi trường tích hợp được bỏ qua. Ruff và contract fixtures đạt. CI thực thi các bộ kiểm thử theo môi trường tương ứng.
