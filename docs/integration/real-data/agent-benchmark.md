# Đối chiếu Agent với các thuật toán RCA

[JSON dùng cho dashboard](evidence/agent-benchmark.json) được tính trên kịch bản có nhãn [S002](../../../evaluation/scenarios/S002_binance_schema_drift.yaml). FinObs dựng lại dữ liệu mô phỏng từ [FakeWorld](../../../agent/tools/fake_world.py), dùng seed 2 và khung 03:00–03:20 UTC ngày 27/10/2026. Ca này thay trường giá và kiểu mã giao dịch trên nguồn Binance. Việc tiêm lỗi không cho biết Binance từng gặp sự cố tương tự.

## Kết quả trên cùng một sự cố

| Cách điều tra | Tài sản đứng đầu | AC@1 | Trích dẫn hợp lệ | Token | Thời gian chạy Agent |
| --- | --- | ---: | ---: | ---: | ---: |
| Heuristic theo lineage | `finobs:raw.binance.trade` | 1/1 | — | — | — |
| BARO của FinObs | `finobs:raw.binance.trade` | 1/1 | — | — | — |
| RCD của FinObs | `finobs:raw.binance.trade` | 1/1 | — | — | — |
| Hybrid | `finobs:raw.binance.trade` | 1/1 | — | — | — |
| Groq GPT-OSS-120B, v1.1.0 | Kết luận bị từ chối | 0/1 | 0 | 7.320 | 4,6077 giây |
| Groq GPT-OSS-120B, v1.2.0 | `finobs:raw.binance.trade` | 1/1 | 3 | 8.131 | 3,7912 giây |

AC@1 chấm tài sản gốc trùng nhãn ở hạng đầu. AC@3 tính đến hạng ba. Trường hợp đồng hạng được chia điểm theo [hit_at](../../../observability/rca/methods.py). Cả bốn phương pháp truyền thống dùng cùng đồ thị, cảnh báo và chuỗi chỉ số mô phỏng. Mốc phân tách là cảnh báo sớm nhất. Heuristic chỉ dùng cảnh báo và đồ thị. Agent tự chọn công cụ.

Cả hai lần điều tra đã có gợi ý `--source binance`. Prompt v1.2.0 còn chỉ ra đúng loại lỗi `FT07_schema_drift`. Ba bằng chứng đến từ `read_incident`. Việc gọi `read_config` lần này thất bại, do đó đề xuất sửa schema chưa được kiểm chứng. Thuật toán xếp hạng truyền thống chỉ dự đoán tài sản nên không chấm loại lỗi cho chúng.

Mỗi prompt mới có một lần đo trên cùng một kịch bản. Cỡ mẫu này chưa đủ để xếp hạng mô hình hoặc suy rộng ra dữ liệu thật. Thời gian trên đo từ lúc bắt đầu điều tra, chưa có số đo từ khi phát sinh sự cố. Không có đơn giá cho hai lượt gọi. Giá trị chi phí được giữ là `null`.

## Tái lập trên máy demo

Tại thư mục gốc nhánh bàn giao, kích hoạt `.venv-it` và chạy lệnh sau để kiểm tra lại hai báo cáo cũ. Lệnh chạy cục bộ, không gọi API.

```powershell
python -m evaluation.bench.agent_benchmark
```

Lệnh cần hai tệp `reports/integration/llm/first-test.json` và `second-test.json` do phiên PowerShell trên máy demo tạo. Chúng được loại khỏi Git để tránh phát tán nội dung công cụ. Script kiểm tra đầu vào, so sánh kết quả đọc sự cố với FakeWorld, kiểm tra lại trích dẫn và lưu mã SHA-256 của mỗi báo cáo. Có thể so sánh `reports/integration/llm/agent-benchmark.json` với bản đã làm sạch trong thư mục evidence.

## Ba ca bổ sung để chạy thử

Từ bản Git mới tải, có thể dựng ba ca độc lập bằng dữ liệu BTC tổng hợp của Sprint 8. Lệnh mặc định chỉ dùng bốn thuật toán cục bộ.

```powershell
python -m evaluation.bench.agent_benchmark --fixture
```

| Công thức tiêm lỗi | Sàn | Tình huống |
| --- | --- | --- |
| S206 | Binance | Ngừng nhận dữ liệu |
| S216 | Coinbase | Giảm số lượng giao dịch |
| S226 | Kraken | Giao dịch trùng |

Giữ nguồn, cường độ và seed của công thức, thay mã gốc bằng BTC của sàn trong dữ liệu thử. Script bỏ chỉ số vi phạm contract chỉ tính ở nguồn bị tiêm lỗi để tránh lộ đáp án. Mỗi khung điều tra dùng 15 phút trước và 5 phút kể từ cảnh báo đầu tiên. Bốn thuật toán đều tìm đúng tài sản đứng đầu ở ba ca đã chạy trên máy demo. Xem `reports/integration/llm/fixture-baselines.json`. Ba ca này được tính riêng vì chưa có lượt Groq tương ứng.

Khi đã cấu hình `FINOBS_LLM_API_KEY` của Groq và `FINOBS_LLM_BASE_URL=https://api.groq.com/openai/v1` trong phiên PowerShell, lệnh dưới đây cho phép gọi GPT-OSS-120B trên chính ba ca tổng hợp. Có thể dùng hạn mức API, mỗi ca tối đa 5 bước, ngân sách 12.000 token được kiểm tra trước mỗi bước, giới hạn 180 giây. Yêu cầu HTTP có thể được thử lại. Chỉ chạy khi có đủ hạn mức.

```powershell
python -m evaluation.bench.agent_benchmark --fixture --with-agent
```

Agent nhận mã sự cố ẩn danh cùng khung thời gian. Lệnh không truyền nguồn nghi ngờ hoặc nhãn kịch bản cho Agent. Báo cáo mới ở `reports/integration/llm/fixture-groq.json`. Kiểm tra `status` từng ca để phân biệt giới hạn API, kết luận bị từ chối và kết quả hoàn thành. Hai lệnh bổ sung giữ nguyên báo cáo S002 của dashboard.
