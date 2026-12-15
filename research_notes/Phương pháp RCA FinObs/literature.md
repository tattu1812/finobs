# Tài liệu cho báo cáo FinObs

## Phương pháp nào là nguồn của ba thuật toán?

### Takeaway
BARO và RCD là hai phương pháp khác nhau về thiết kế và giả định. Thuật toán xếp hạng dựa trên độ lệch robust hay quan hệ có điều kiện trong FinObs cần được mô tả theo đúng phần nhóm thực hiện.

### Cited Findings

- Pham, Ha và Zhang (2024) dùng BOCPD đa biến để ước lượng thời điểm lỗi, rồi dùng RobustScorer so sánh metric ở hai phía của thời điểm đó. Phần đánh giá sử dụng Avg@5 ở cấp service và metric. [BARO, arXiv:2405.09330](https://arxiv.org/abs/2405.09330)
- Ikram, Chakraborty, Mitra, Saini, Bagchi và Kocaoglu (NeurIPS 2022) mô hình hóa sự cố như một can thiệp, học cấu trúc cục bộ bằng kiểm định độc lập có điều kiện và tìm kiếm phân cấp. [RCD, DOI 10.52202/068431-2259](https://proceedings.neurips.cc/paper_files/paper/2022/hash/c9fcd02e6445c7dfbad6986abee53d0d-Abstract.html)
- Adams và MacKay (2007) suy luận trực tuyến phân phối hậu nghiệm của số bước kể từ lần thay đổi chế độ gần nhất. [BOCPD, arXiv:0710.3742](https://arxiv.org/abs/0710.3742)

### Inferences

- Phân biệt rõ bản triển khai lấy cảm hứng từ bài báo với tái lập nguyên bản. Đồ thị lineage cung cấp đường phụ thuộc pipeline, nhưng bản thân một cạnh lineage chưa chứng minh nhân quả cho một sự cố cụ thể.

### Gaps

- Không chuyển số hiệu năng trên microservice trong bài gốc sang FinObs. Định nghĩa riêng cách cho điểm sự cố bỏ sót và điểm hòa khi đánh giá.

## Nguồn nào hỗ trợ các nhận định về xử lý luồng?

### Takeaway
Lý thuyết về thời gian sự kiện và kết quả tăng dần hỗ trợ giải thích lựa chọn đánh đổi giữa trễ, chi phí và độ đầy đủ của FinObs.

### Cited Findings

- Akidau và cộng sự (PVLDB 8(12), 2015, 1792–1803) trình bày mô hình Dataflow cho dữ liệu không giới hạn, đến sai thứ tự. [DOI 10.14778/2824032.2824076](https://doi.org/10.14778/2824032.2824076)
- Armbrust và cộng sự (SIGMOD 2018) mô tả cách Spark chuyển truy vấn quan hệ thành xử lý tăng dần trên luồng sự kiện. [DOI 10.1145/3183713.3190664](https://doi.org/10.1145/3183713.3190664)
- Schelter và cộng sự (PVLDB 11(12), 2018, 1781–1794) triển khai cả kiểm tra ràng buộc lẫn giám sát chuỗi metric chất lượng trên Spark. [Bài gốc](https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf) · [DOI 10.14778/3229863.3229867](https://doi.org/10.14778/3229863.3229867)

### Inferences

- Trong phần Related Work, mô tả đóng góp riêng của FinObs qua đối chứng liên sàn và bản chính thức D+1. Gán cho công trình Schelter giới hạn chỉ kiểm ràng buộc tĩnh sẽ bỏ sót khả năng phân tích chuỗi metric trong bài.

### Gaps

- Tính đúng của đường dẫn Spark phải dẫn chứng bằng kiểm thử hoặc chạy thực nghiệm của FinObs.

## Bản nháp cần sửa những trích dẫn nào?

### Takeaway
Hai khóa trong Introduction chưa có trong tệp BibTeX bổ sung. Bài CIDR về lakehouse có bản xuất bản xác thực nhưng cần thay trong danh mục nếu chỉ chấp nhận tài liệu có DOI hoặc arXiv.

### Cited Findings

- Khóa `li2012truth` có thể dùng bản PVLDB của Xian Li, Xin Luna Dong, Kenneth Lyons, Weiyi Meng và Divesh Srivastava, *Truth Finding on the Deep Web: Is the Problem Solved?*, 6(2), 97–108. Nghiên cứu gồm dữ liệu cổ phiếu và chuyến bay trên Web. [DOI 10.14778/2535568.2448943](https://doi.org/10.14778/2535568.2448943) · [arXiv:1503.00303](https://arxiv.org/abs/1503.00303)
- Khóa `foidl2023pipeline` dẫn Harald Foidl, Valentina Golendukhina, Rudolf Ramler và Michael Felderer, *Data pipeline quality: Influencing factors, root causes of data-related issues, and processing problem areas for developers*, Journal of Systems and Software 207 (2024), 111855. [DOI 10.1016/j.jss.2023.111855](https://doi.org/10.1016/j.jss.2023.111855)
- Bài CIDR 2021 của Armbrust, Ghodsi, Xin và Zaharia có bản hội nghị. [Ấn bản CIDR](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf)

### Inferences

- Sửa câu đầu về lakehouse để mô tả chính kiến trúc FinObs, hoặc thay bằng nhận định cụ thể về Spark đi kèm bài SIGMOD. Đổi thứ tự RQ trong Introduction cũ để RQ1 là báo giả, RQ2 là đối soát và RQ3 là RCA.

### Gaps

- Chưa xác nhận DOI/arXiv của riêng bài CIDR 2021. Không gán DOI của bài Structured Streaming hay Delta Lake cho bài CIDR.
