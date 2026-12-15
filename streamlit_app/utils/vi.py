"""Vietnamese display names for classic views. Never translate API parameters or source rows."""
from __future__ import annotations

from typing import Any

# Keep the vocabulary next to the UI. The metric catalog and API keys remain unchanged.
METRICS = {
    "last_live_trade_age_seconds": "Tuổi giao dịch mới nhất",
    "trading_freshness_seconds": "Thời gian giao dịch kể từ lần khớp gần nhất",
    "ingest_delay_p95_ms": "Độ trễ thu nhận P95",
    "trade_count_1m": "Số giao dịch mỗi phút",
    "received_bytes_1m": "Dữ liệu nhận mỗi phút",
    "price_p50_5m": "Giá trung vị trong 5 phút",
    "trade_size_p95_5m": "Khối lượng giao dịch P95 trong 5 phút",
    "contract_violation_count_1m": "Bản ghi sai cấu trúc mỗi phút",
    "contract_violation_rate_1m": "Tỷ lệ bản ghi sai cấu trúc mỗi phút",
    "recorder_disconnect_count_5m": "Số lần mất kết nối trong 5 phút",
    "recorder_error_count_5m": "Lỗi thu thập trong 5 phút",
    "cross_source_return_gap_5m": "Chênh lệch lợi suất liên sàn trong 5 phút",
    "table_freshness_seconds": "Tuổi phiên bản bảng mới nhất",
    "return_1m_bps": "Lợi suất một phút",
    "close_price_1m": "Giá đóng cửa một phút",
    "close_price": "Giá đóng cửa",
    "cross_source_spread_bps": "Chênh lệch giá liên sàn",
    "trade_id_gap_count": "Số khoảng trống ID giao dịch",
    "trade_id_gap_missing_total": "Tổng ID giao dịch thiếu",
    "trade_id_duplicate_count": "Số ID giao dịch trùng",
    "trade_id_out_of_order_count": "Số ID giao dịch sai thứ tự",
    "trade_id_duplicate_count_1m": "ID giao dịch trùng mỗi phút",
    "trade_id_out_of_order_count_1m": "ID sai thứ tự mỗi phút",
    "trade_id_gap_missing_1m": "ID giao dịch thiếu mỗi phút",
    "reconciliation_match_ratio": "Tỷ lệ khớp khi đối soát",
    "reconciliation_missing_trades": "Giao dịch thiếu khi đối soát",
    "reconciliation_extra_trades": "Giao dịch thừa khi đối soát",
    "reconciliation_value_mismatch": "Sai lệch giá trị khi đối soát",
    "source_trust_score": "Độ tin cậy của nguồn",
}

SLOS = {
    "live_freshness_crypto": "Độ mới của giao dịch tiền mã hóa",
    "live_freshness_vnstock": "Độ mới của giao dịch VNStock",
    "ingest_volume_availability": "Khả năng tiếp nhận giao dịch",
    "trade_id_completeness": "Tính liên tục của mã giao dịch",
    "daily_reconciliation_coverage": "Tỷ lệ khớp đối soát D+1",
    "schema_contract_compliance": "Tuân thủ cấu trúc dữ liệu",
    "trade_size_distribution_stability": "Độ ổn định của khối lượng giao dịch",
}

# Column titles are separate from categorical values, e.g. OHLC high vs high severity.
COLUMNS = {
    "id": "Mã", "incident": "Sự cố", "detected_at": "Phát hiện lúc", "detector": "Bộ phát hiện",
    "detectors": "Bộ phát hiện", "alerts": "Cảnh báo", "first_source": "Nguồn đầu tiên",
    "first_symbol": "Mã đầu tiên", "first_metric": "Chỉ số đầu tiên", "first_severity": "Mức độ ban đầu",
    "top_candidate": "Ứng viên đầu", "top_score": "Điểm cao nhất", "alert_id": "Mã cảnh báo",
    "severity": "Mức độ", "metric": "Chỉ số", "source": "Nguồn", "sources": "Số nguồn",
    "symbol": "Mã giao dịch", "symbols": "Các mã", "asset": "Tài sản", "series": "Chuỗi dữ liệu",
    "anomaly_ts": "Thời điểm bất thường", "status": "Trạng thái", "observed": "Giá trị đo", "baseline": "Mốc so sánh", "score": "Điểm",
    "observed_at": "Thời điểm đo", "unit": "Đơn vị", "value": "Giá trị", "pillar": "Nhóm chỉ số",
    "sample_count": "Cỡ mẫu", "count": "Số lượng", "last_seen": "Gần nhất", "ts": "Thời điểm",
    "minute": "Phút", "symbol_std": "Mã liên sàn", "symbol_canonical": "Mã chuẩn", "open": "Mở cửa",
    "high": "Cao nhất", "low": "Thấp nhất", "close": "Đóng cửa", "volume": "Khối lượng",
    "trade_count": "Số giao dịch", "gap_start": "Bắt đầu thiếu", "gap_end": "Phút thiếu cuối",
    "minutes": "Số phút", "divergence_bps": "Độ lệch (bps)", "rank": "Hạng", "candidate": "Ứng viên",
    "node": "Nút", "heuristic_rank": "Hạng theo luồng dữ liệu", "baro_rank": "Hạng BARO",
    "rcd_rank": "Hạng RCD", "methods_agreeing": "Số phương pháp", "evidence": "Bằng chứng",
    "state": "Trạng thái", "as_of": "Cập nhật lúc", "trust_score": "Điểm tin cậy", "field": "Trường",
    "component": "Thành phần", "gauge": "Chỉ số", "age": "Thời gian đã qua", "time": "Thời gian",
    "job": "Tác vụ", "instance": "Tiến trình", "query": "Truy vấn", "stat": "Thống kê",
    "layer": "Tầng", "row_count": "Số dòng", "bronze_minus_silver": "Bronze − Silver",
    "bronze": "Bronze", "silver": "Silver", "gold": "Gold", "gold_ohlcv": "Gold · Nến",
    "gold_spread": "Gold · Chênh lệch", "run": "Lượt chạy", "generated": "Số dòng tạo ra",
    "kafka→bronze wait (s)": "Chờ Kafka → Bronze (giây)",
    "slo": "Mục tiêu (SLO)", "target": "Mục tiêu", "actual": "Thực tế", "window_days": "Số ngày",
    "sli": "Chỉ số (SLI)", "budget_allowance_min": "Thời gian sai lệch cho phép (phút)",
    "schedule": "Lịch", "owner": "Phụ trách", "burn_rate_windows": "Cửa sổ đánh giá",
    "description": "Mô tả", "endpoint": "Đường dẫn API", "purpose": "Chức năng", "http": "HTTP",
    "latency_ms": "Độ trễ (ms)", "mode": "Chế độ", "detail": "Chi tiết", "setting": "Thiết lập",
    "env": "Biến môi trường", "item": "Hạng mục", "step": "Bước", "result": "Kết quả",
    "note": "Ghi chú", "at": "Thời điểm", "level": "Mức độ", "verdict": "Kết luận", "basis": "Căn cứ",
    "scenario_id": "Mã kịch bản", "scenario": "Kịch bản", "fault_type": "Loại lỗi",
    "expected_detectors": "Bộ phát hiện dự kiến", "actual_detectors": "Bộ phát hiện đã báo",
    "phase": "Giai đoạn", "detection_latency_wall_s": "Thời gian phát hiện (giây)",
    "unmatched_class": "Nhóm cảnh báo chưa khớp", "truth": "Nguồn gây lỗi", "top3": "Ba vị trí đầu",
    "ac1": "AC@1", "ac3": "AC@3", "avg5": "Avg@5", "type": "Loại", "action": "Hành động",
    "expected": "Dự kiến", "changed_records": "Bản ghi thay đổi", "new_alerts": "Cảnh báo mới",
    "matches": "Số khớp", "ambiguous": "Chưa phân định", "first_match": "Khớp lần đầu",
    "tests": "Số kiểm thử", "seconds": "Số giây", "suite": "Bộ kiểm thử", "check": "Nội dung kiểm tra",
}

VALUES = {
    "binance": "Binance", "coinbase": "Coinbase", "kraken": "Kraken", "vnstock": "VNStock",
    "freshness": "Độ mới", "latency": "Độ trễ", "volume": "Khối lượng", "completeness": "Độ đầy đủ",
    "completeness / trade gap": "Độ đầy đủ và ID thiếu", "duplicates": "Trùng lặp", "ordering": "Thứ tự",
    "validity (contract)": "Tính hợp lệ", "schema": "Cấu trúc dữ liệu", "distribution": "Phân phối",
    "cross-source consistency": "Nhất quán liên sàn", "cross_source": "Liên sàn",
    "lineage freshness": "Độ mới của bảng", "lineage": "Luồng dữ liệu",
    "pipeline_health": "Tình trạng hệ thống", "reconciliation": "Đối soát",
    "seconds": "giây", "milliseconds": "ms", "trades": "giao dịch", "bytes": "byte",
    "quote_currency_per_base": "giá theo đồng định giá", "base_asset_units": "đơn vị tài sản cơ sở",
    "records": "bản ghi", "ratio": "tỷ lệ", "events": "sự kiện", "basis_points": "bps",
    "trading_seconds": "giây giao dịch", "gaps": "khoảng thiếu", "ids": "ID", "fields": "trường",
    "rows/min": "dòng/phút", "rows": "dòng", "days": "ngày", "minutes": "phút",
    "rule_threshold": "Ngưỡng cố định", "historical_bounds": "Biên lịch sử",
    "zscore": "Điểm Z", "zscore_single": "Điểm Z từng nguồn", "cross_source_c1": "C1 liên sàn",
    "heuristic": "Quy tắc theo luồng dữ liệu", "baro": "BARO", "rcd": "RCD", "hybrid": "Kết hợp",
    "critical": "Nghiêm trọng", "high": "Cao", "medium": "Trung bình", "low": "Thấp", "info": "Thông tin",
    "open": "Đang mở", "resolved": "Đã xử lý", "warn": "Cảnh báo", "warning": "Cảnh báo",
    "ok": "Đạt", "unknown": "Chưa rõ", "empty": "Trống", "no_data": "Không có dữ liệu",
    "no data": "Không có dữ liệu", "source_unavailable": "Nguồn không phản hồi", "error": "Lỗi",
    "insufficient_data": "Chưa đủ dữ liệu", "all": "Tất cả", "any": "Tất cả", "n/a": "Chưa có",
    "live": "Trực tiếp", "historical": "Lịch sử", "snapshot": "Bản lưu", "stale": "Chậm cập nhật",
    "synthetic": "Dữ liệu mô phỏng", "simulated": "Mô phỏng", "disconnected": "Mất kết nối",
    "unavailable": "Chưa khả dụng", "available": "Khả dụng", "timeout": "Quá thời gian chờ",
    "not measured": "Chưa đo", "not probed": "Chưa kiểm tra", "no c1 evidence": "Chưa có số liệu C1",
    "healthy": "Ổn định", "scored": "Đã chấm điểm", "up": "Đang chạy", "down": "Không phản hồi", "static": "Sơ đồ tĩnh",
    "pass": "Đạt", "fail": "Không đạt", "blocked": "Bị chặn", "not run": "Chưa chạy",
    "not_run": "Chưa chạy", "not yet": "Chưa sẵn sàng", "pass (conditional)": "Đạt có điều kiện",
    "pre_run": "Trước khi chạy", "history_burst": "Phát lại lịch sử", "market_event": "Biến động thị trường",
    "data_incident": "Sự cố dữ liệu", "normal": "Bình thường", "ambiguous": "Chưa phân định",
    "single_alert": "Một cảnh báo", "hose_vn30": "Giờ giao dịch HOSE", "24x7": "24/7",
    "ft01_stale_feed": "FT01 · Nguồn chậm cập nhật", "ft04_history_replay": "FT04 · Phát lại lịch sử",
    "ft09_value_anomaly": "FT09 · Giá trị bất thường",
    "ft02_volume_loss": "FT02 · Mất giao dịch", "ft03_duplicate_events": "FT03 · Trùng giao dịch",
    "ft05_late_out_of_order": "FT05 · Trễ và sai thứ tự", "ft06_clock_skew": "FT06 · Lệch đồng hồ",
    "ft07_schema_drift": "FT07 · Thay đổi cấu trúc", "ft08_type_precision": "FT08 · Sai độ chính xác",
    "ft10_cross_source_mismatch": "FT10 · Lệch giá liên sàn", "ft12_null_spike": "FT12 · Tăng giá trị trống",
}

_REASONS = {"same_source": "Cùng nguồn", "same_symbol": "Cùng mã", "within_window": "Trong vòng",
            "lineage_connected": "Liên kết dữ liệu"}


def label(value: Any) -> str:
    """Translate a known category or compound series name, preserving user symbols and IDs."""
    if value is None:
        return "—"
    text = str(value)
    key = text.lower()
    for vocab in (METRICS, SLOS, VALUES, COLUMNS):
        if key in vocab:
            return vocab[key]
    source, sep, name = text.partition(" · ")
    if sep and source in ("binance", "coinbase", "kraken", "vnstock"):
        return f"{VALUES[source]} · {name}"
    if "," in text:
        names = [name.strip() for name in text.split(",")]
        if all(name in VALUES for name in names):
            return ", ".join(VALUES[name] for name in names)
    reason, _, detail = text.partition(":")
    if reason == "within_window" and detail.endswith("s") and detail[:-1].isdigit():
        return f"Trong vòng {detail[:-1]} giây"
    if reason in _REASONS and detail:
        return f"{_REASONS[reason]} {label(detail)}"
    return text
