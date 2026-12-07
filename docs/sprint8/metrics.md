# Đánh giá xếp hạng nguyên nhân

Avg@5 = (AC@1 + AC@2 + AC@3 + AC@4 + AC@5) / 5. Với N sự cố, AC@k bằng tổng điểm trúng top k chia N. Sự cố bỏ sót và nguyên nhân vắng mặt nhận 0. Runner xuất ba mẫu số: toàn bộ sự cố eval, các sự cố phát hiện được, và các ca khó có nhiều ứng viên heuristic. Thời điểm cảnh báo dùng để mở cửa sổ được chọn theo đáp án như runner S6 nên đây là đánh giá có điều kiện. Ground truth chỉ dùng để chọn cửa sổ và chấm điểm.

BARO-inspired so độ lệch lớn nhất sau cảnh báo với trung vị/MAD trước cảnh báo. RCD-inspired dùng thống kê Fisher z của tương quan riêng phần giữa metric và biến trước/sau sự cố, có điều kiện trên trung vị metric cùng tài sản của các nút lineage kề hoặc chung nút con. Đây là xấp xỉ tuyến tính, chuỗi tự tương quan làm hạn chế diễn giải nhân quả. Hybrid cộng nghịch đảo (60 + hạng) giữa ba phương pháp. Các node trung gian chỉ đủ điều kiện xếp hạng khi có quan sát hoặc cảnh báo. Bằng điểm chia cùng hạng. Một nhóm t ứng viên bằng điểm tranh s chỗ còn lại nhận min(1,s/t) điểm mỗi ứng viên. Heuristic lịch sử giữ thứ tự gốc để so sánh với S6. Ba nguồn khiến AC@3 ít giá trị phân biệt.

API đọc snapshot JSON theo FINOBS_API_SNAPSHOT lúc khởi động hoặc tạo replay tổng hợp mặc định. Xem /docs để truy vấn incidents, bằng chứng, điểm tin cậy và mục tiêu SLO. Trạng thái LLM thật ở đợt đánh giá ngoại tuyến là `not_run`.


Trong runner với capture S6, loại contract_violation_count_1m khỏi tất cả đầu vào BARO/RCD vì bước chuẩn bị lịch sử chỉ kiểm schema cho nguồn mục tiêu. Điều này cũng làm mất tín hiệu chỉ có ở schema.
