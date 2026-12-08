# Báo cáo cuối kỳ FinObs

Bản nộp là [finobs-final-report.pdf](finobs-final-report.pdf), tiếng Anh theo mẫu IEEEtran một cột. Phần thân và tài liệu tham khảo nằm ở 11 trang đầu. Phụ lục trình bày 11 nhóm lỗi và nhóm đối chứng trên 12 trang, kèm kết quả từng kịch bản.

Biên dịch từ thư mục này với TeX Live có IEEEtran, font Times và BibTeX.

```sh
latexmk -pdf -halt-on-error finobs-final-report.tex
```

Để tái tạo các hình PDF vector và bảng phụ lục từ các CSV/JSON đã lưu, chạy `python3 figures.py` với matplotlib trước khi biên dịch. Các phép đo Sprint 8 có thể tái lập từ thư mục gốc bằng `make sprint8-results`. Các tham số máy, phạm vi đo và đầu vào từng bảng được liệt kê trong [báo cáo thực nghiệm](../sprint8/results.md).
