# Bàn giao Sprint 8 — Trung Nguyễn, Evaluation

**Trạng thái:** Hoàn thành các phần tổng hợp độc lập trên artifact hiện có; bàn giao kết quả sơ bộ và chờ các dependency bên dưới. Chưa tuyên bố nghiệm thu thực nghiệm cuối cùng.

## Phạm vi và kết quả

Tổng hợp MTTD, detection metrics và hình thực nghiệm; tập hợp bằng chứng RQ1–RQ3, routing và scalability sẵn có; xác định phần thiếu cho MTTDiag và ablation. Kết quả Bronze hai nguồn gồm **122 scenario**: 100 incident, 22 control và 10 loại lỗi. Đây là bộ riêng với bộ legacy 132 scenario; FT02 chưa xác minh và không nằm trong bộ 122.

Theo artifact sơ bộ, 90/100 incident được phát hiện; MTTD mean/median/p95 lần lượt là 130,7/60/360 giây trên các incident được phát hiện. Precision/recall/F1 cấp scenario lần lượt là 89,11%/90%/89,55%; có 567 alert không khớp và 11/22 control có alert không khớp. Tổng hợp tuning + eval chỉ có tính mô tả. Tập tuning dùng BTC, eval dùng BTC/ETH; cửa sổ trong cùng tập có thể chồng lấn.

Bronze là capture tái dựng, không khẳng định khôi phục thứ tự producer toàn cục; C1 hai nguồn có thể quy kết `ambiguous`. RQ2 hiện dùng fixture tổng hợp và độ trễ batch mô phỏng; RQ3 capture legacy có phạm vi đánh giá theo cảnh báo chọn bằng ground truth. Routing suppression không phải ablation detector đầy đủ. Kết quả từ [PR #35](https://github.com/tattu1812/finobs/pull/35) là nguồn scalability/sketch riêng, chưa thay thế xác nhận cuối cùng.

Provenance benchmark gốc trong `bronze_two_sources/metrics.json` được giữ nguyên: commit nền `ca70f741da7c7010b0253506d069a3d3acbc1703` và hash working tree lúc chạy. Đường dẫn evidence đã được sửa sau benchmark, trước commit S6–S7; không coi artifact là kết quả sinh từ commit mới. Policy coverage là tạm thời. Không dùng runtime RCA làm MTTDiag; các mục chưa có dữ liệu giữ `NOT_AVAILABLE`.

## 18 file S8 đã bàn giao

```text
evaluation/bench/render_s8_visuals.py
evaluation/results/sprint8/bronze_two_sources/detection_summary.csv
evaluation/results/sprint8/bronze_two_sources/metrics.json
evaluation/results/sprint8/bronze_two_sources/mttd_by_fault.csv
evaluation/results/sprint8/trung_s8_visuals/01_mttd_bronze_122.png
evaluation/results/sprint8/trung_s8_visuals/02_detection_bronze_122.png
evaluation/results/sprint8/trung_s8_visuals/03_rq1_legacy_controls.png
evaluation/results/sprint8/trung_s8_visuals/04_rq2_synthetic.png
evaluation/results/sprint8/trung_s8_visuals/05_rq3_ranking.png
evaluation/results/sprint8/trung_s8_visuals/06_routing_suppression_legacy.png
evaluation/results/sprint8/trung_s8_visuals/07_scalability_pr35.png
evaluation/results/sprint8/trung_s8_visuals/mttd_pr35.csv
evaluation/results/sprint8/trung_s8_visuals/mttdiag_availability.csv
evaluation/results/sprint8/trung_s8_visuals/routing_suppression_legacy.csv
evaluation/results/sprint8/trung_s8_visuals/rq1_legacy_controls.csv
evaluation/results/sprint8/trung_s8_visuals/rq2_synthetic_fixture.csv
evaluation/results/sprint8/trung_s8_visuals/rq3_legacy_and_synthetic.csv
evaluation/results/sprint8/trung_s8_visuals/scalability_pr35.csv
```

## Dependency cần bổ sung

| Phụ trách phối hợp | Còn thiếu | Artifact cần bổ sung |
|---|---|---|
| Khánh / người tiếp quản | MTTDiag theo scenario; RQ3 trên capture cho các phương pháp chưa đo | ID scenario, fault type, timestamp bắt đầu incident và timestamp hoàn tất chẩn đoán; danh sách ứng viên RCA có thứ hạng, ground truth và trạng thái bỏ sót. |
| Hải Anh | RQ1 đầy đủ và ablation C1 | Kết quả baseline/C1 theo cùng tín hiệu và các ngày biến động có nhãn; bảng từng biến thể ablation, dataset, cấu hình, seed, false alerts và recall. |
| Trung Data | RQ2 trên dữ liệu thật và đối soát D+1 | Capture theo ngày và manifest, file giao dịch chính thức D+1 cùng ngày và checksum, kết quả đối soát theo mã/giờ và trạng thái ngày. |
| Tú | Xác nhận scalability cuối cùng và overhead sketch | Bộ kết quả và provenance cuối cùng từ PR #35, cấu hình và số lần chạy; bảng CPU/RAM, runtime và sai số sketch so với exact theo kích thước cửa sổ. |

## Dẫn chứng

- [Main tại commit nền `ca70f741`](https://github.com/tattu1812/finobs/tree/ca70f741da7c7010b0253506d069a3d3acbc1703).
- [Kết quả Sprint 8 trên commit nền](../../../docs/sprint8/results.md) — phạm vi RQ1–RQ3, dữ liệu tổng hợp và scalability trước đó.
- [Các phép đo cần bổ sung](../../../docs/sprint9/pending-validation.md) và [trạng thái yêu cầu](../../../docs/sprint9/requirements-status.md) — dẫn chứng dependency, không thay đổi nội dung S9.
- [PR #35 của Tú](https://github.com/tattu1812/finobs/pull/35) — scalability, sketch và provenance của thí nghiệm tương ứng.
