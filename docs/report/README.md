# Báo cáo cuối kỳ FinObs

Bản nộp là [finobs-final-report.pdf](finobs-final-report.pdf): tiếng Việt, theo mẫu IEEEtran hai cột (`journal`), 12 trang.

- Trang 1–9: phần thân (giới thiệu, cơ sở, kiến trúc, thiết kế thực nghiệm, C1–C3, FinObs-Bench, thảo luận, phân công, kết luận).
- Trang 9–12: Phụ lục A, kết quả từng kịch bản trong 132 kịch bản FinObs-Bench (11 họ lỗi và nhóm đối chứng), lời cảm ơn và tài liệu tham khảo.

**Trước khi nộp:** điền MSSV của từng thành viên vào [members.tex](members.tex) (đang để `2402xxxx`) rồi biên dịch lại.

## Cấu trúc nguồn

| Tệp | Nội dung |
|---|---|
| `finobs-final-report.tex` | Tệp chính: tiêu đề, tóm tắt, mục 1–5 (đến C1) |
| `findings.tex` | C2 (đối soát với tệp Binance) và C3 (xếp hạng nguồn) |
| `discussion.tex` | FinObs-Bench, quy trình điều tra, thảo luận, giới hạn, kết luận |
| `members.tex` | Bảng phân công thành viên |
| `appendix.tex`, `annex-vi.tex` | Phụ lục A; `annex-vi.tex` do `paper_figures.py` sinh |
| `bibliography.tex` | Tài liệu tham khảo theo định dạng IEEE |
| `plots/` | Hình vector do `paper_figures.py` sinh, cùng ảnh chụp bảng giá trực tiếp |

Các tệp `rq-results.tex`, `scenario-atlas.tex`, `figures.py`, `figures/` và `drafts/` thuộc bản tiếng Anh trước đây (Sprint 9), được giữ để tham chiếu và không còn nằm trong bản nộp.

## Biên dịch

Cần XeLaTeX (TeX Live hoặc MiKTeX) có lớp IEEEtran và font Times New Roman; nếu thiếu, tệp tự dùng TeX Gyre Termes.

```sh
xelatex finobs-final-report.tex
xelatex finobs-final-report.tex
```

Chạy hai lần để cập nhật số bảng, hình và trích dẫn. Để sinh lại hình và phụ lục từ các tệp kết quả đã lưu, chạy `python paper_figures.py` (cần matplotlib) trước khi biên dịch.
