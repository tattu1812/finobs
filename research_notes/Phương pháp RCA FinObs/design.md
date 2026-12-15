# Kiến trúc và nghiệm thu FinObs

## Phạm vi của đặc tả

### Takeaway
Bảng 5 và 6 trong đặc tả nhóm định nghĩa 23 FR và 12 NFR. NFR-03 yêu cầu giảm ít nhất 50% báo sai trên ngày biến động, trong khi recall giảm tối đa 5 điểm phần trăm. Nhóm có thêm mục tiêu vận hành ≤1 báo sai/ngày.

### Cited Findings
- Bảng yêu cầu chính thức và kiến trúc bốn tầng nằm ở trang 3–5. [Đặc tả thiết kế](../../../Dự%20án/SolutionDesign.pdf)
- Kết quả ghi 1,143 phút có báo giả/giờ trên đối chứng, tương đương xấp xỉ 27 phút/ngày nếu ngoại suy. Một phút có báo sai và một sự cố báo sai là hai đơn vị khác nhau. [S6](../../docs/sprint6/results.md)

### Inferences
- Phải báo mẫu số, đơn vị, số ngày và phạm vi oracle khi so sánh phương pháp.

### Gaps
- Chưa có loạt ngày biến động độc lập, cặp số recall và báo sai đủ để kết luận NFR-03.

## Minh chứng vận hành

### Takeaway
Pipeline đã có dữ liệu crypto ở ba tầng. Số liệu snapshot không xác nhận tính sẵn sàng 14 ngày.

### Cited Findings
- Snapshot ngày 29/11 có 1.329.406 hàng Bronze (gồm 1.000 hàng vnstock), 1.324.184 hàng Silver và 4.189 hàng Gold. [Nghiệm thu hạ tầng](../../docs/sprint7/infrastructure-stabilization.md)
- Thử replay 500 mã trên DryRunSink mất 118,39 s dựng metric và 0,34 s cho detector trong 3 phút dữ liệu. [Bản ghi đo](../../reports/sprint6/scalability.json)

### Inferences
- Thời gian dựng metric chi phối chi phí CPU ước tính; cần đo riêng overhead và độ trễ end-to-end khi có stack.

### Gaps
- Chưa có báo cáo kiểm tra độc lập toàn chuỗi Silver/Gold với dữ liệu vnstock.
