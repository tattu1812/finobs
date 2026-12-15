"""Vietnamese explanations based on measured fields and detector configuration only."""
from __future__ import annotations

from typing import Any

from streamlit_app.utils.timefmt import fmt_ts
from streamlit_app.utils.transform import detector_config, node_label, parse_candidate_evidence, split_detectors
from streamlit_app.utils.vi import label


def _fmt(value: Any) -> str:
    if isinstance(value, float):
        return f"{value:,.4g}".translate(str.maketrans(".,", ",."))
    return str(value)


def detector_info(detector: str) -> str:
    cfg = detector_config()
    if detector == "rule_threshold":
        rules = ", ".join(f"{label(r['metric'])} {r['op']} {_fmt(r['threshold'])}" for r in cfg.get("rules", []))
        return f"Các quy tắc cố định trong config/detectors.yaml gồm {rules}."
    if detector == "zscore_single":
        z = cfg.get("zscore_single", {})
        metrics = ", ".join(map(label, z.get("metrics", [])))
        scale = "độ lệch tuyệt đối trung vị (MAD)" if z.get("robust_mad") else "độ lệch chuẩn"
        return (f"Điểm Z của chỉ số {metrics} dùng {scale}, cửa sổ {z.get('window')} mẫu "
                f"và ngưỡng {_fmt(z.get('threshold'))}.")
    if detector == "historical_bounds":
        h = cfg.get("historical_bounds", {})
        metrics = ", ".join(map(label, h.get("metrics", [])))
        return (f"Chỉ số {metrics} được so với hai phân vị {_fmt(h.get('lower_quantile'))} và "
                f"{_fmt(h.get('upper_quantile'))} của lịch sử. Theo ghi nhận ALG-01, "
                "mẫu lịch sử vẫn chứa các điểm từng phát cảnh báo.")
    if detector == "cross_source_c1":
        c = cfg.get("cross_source_c1", {})
        return (f"C1 kiểm tra khi giá lệch trên {_fmt(c.get('level_threshold_bps'))} bps hoặc lợi suất lệch "
                f"trên {_fmt(c.get('return_threshold_bps'))} bps so với sàn khác. "
                "C1 dùng BOCPD để tìm điểm thay đổi, lọc biến động toàn thị trường và chấm độ tin cậy của nguồn.")
    return "Chưa tìm thấy cấu hình cho bộ phát hiện này."


def explain(incident: Any, edges: list[tuple[str, str]] | None = None, tz: str = "UTC") -> list[str]:
    """Return Markdown sentences for the selected incident."""
    lines: list[str] = []
    ev = incident.alert_evidence or {}
    first = ev.get("first_alert") if isinstance(ev.get("first_alert"), dict) else None
    start = f"Sự cố được ghi nhận lúc {fmt_ts(incident.detected_at, tz)}"
    if first:
        what = label(first.get("metric"))
        where = " / ".join(label(x) for x in (first.get("source"), first.get("symbol")) if x)
        fields = (("observed", "đo được"), ("baseline", "mốc so sánh"))
        values = [f"{title} {_fmt(first[key])}" for key, title in fields if first.get(key) is not None]
        where = f" tại {where}" if where else ""
        detail = f" ({', '.join(values)})" if values else ""
        lines.append(f"{start}. Bộ phát hiện **{label(first.get('detector'))}** đã cảnh báo về "
                     f"**{what}**{where}{detail}.")
    else:
        names = ", ".join(map(label, split_detectors(incident.detector)))
        lines.append(start + (f" bởi {names}" if names else "") + ".")
    detail_ev = ev.get("evidence", first.get("evidence")) if first else ev
    if isinstance(detail_ev, dict) and detail_ev.get("rule"):
        metric, _, condition = str(detail_ev["rule"]).partition(" ")
        value = f" với giá trị {_fmt(detail_ev['value'])}" if detail_ev.get("value") is not None else ""
        lines.append(f"Quy tắc `{label(metric)} {condition}` được kích hoạt{value}.")
    if isinstance(detail_ev, dict) and detail_ev.get("classification"):
        trust = detail_ev.get("source_trust_score")
        lines.append(f"C1 xếp sai lệch vào nhóm **{label(detail_ev['classification'])}**"
                     + (f", điểm tin cậy nguồn là {_fmt(trust)}" if trust is not None else "") + ".")
    if ev.get("alert_count"):
        reasons = ", ".join(map(label, ev.get("grouping_reasons", [])[:4]))
        lines.append(f"Sự cố gồm {ev['alert_count']} cảnh báo" + (f" ({reasons})" if reasons else "") + ".")
    if not incident.candidates:
        lines.append("Chưa có ứng viên để xác định nguyên nhân từ dữ liệu hiện có.")
        return lines
    top = incident.candidates[0]
    ties = [c for c in incident.candidates if c.rank == top.rank and c is not top]
    ranks = parse_candidate_evidence(top.evidence)
    agree = ", ".join(f"{label(m)} hạng {r}" for m, r in sorted(ranks.items(), key=lambda x: x[1]))
    method = ev.get("method") or getattr(top, "method", None)
    if method in ("heuristic", "heuristic_lineage"):
        algorithm = "Quy tắc theo luồng dữ liệu"
        lines.append("Quy tắc xét các cảnh báo ở những bảng liên quan và thời điểm phát hiện đầu tiên. "
                     "Điểm được quy đổi theo vị trí trong danh sách ứng viên.")
    elif method == "hybrid" or len(ranks) > 1:
        algorithm = "Phương pháp kết hợp"
    else:
        algorithm = "Phân tích nguyên nhân"
    lines.append(f"{algorithm} xếp **{node_label(top.candidate_node)}** đầu tiên với {_fmt(top.score)} điểm"
                 + (f" ({agree})" if agree else "") + ".")
    if ties:
        lines.append("Đồng hạng với " + ", ".join(node_label(c.candidate_node) for c in ties)
                     + ". Cần thêm bằng chứng để phân biệt các ứng viên.")
    elif len(incident.candidates) > 1:
        second = incident.candidates[1]
        lines.append(f"{node_label(second.candidate_node)} xếp hạng {second.rank} với {_fmt(second.score)} điểm.")
    if edges:
        children: dict[str, set[str]] = {}
        for a, b in edges:
            children.setdefault(a, set()).add(b)
        seen, stack = set(), [top.candidate_node]
        while stack:
            for nxt in children.get(stack.pop(), ()):
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        if seen:
            lines.append("Theo sơ đồ luồng dữ liệu, những thành phần có thể chịu ảnh hưởng từ nguồn này gồm "
                         + ", ".join(node_label(n) for n in sorted(seen)) + ".")
    lines.append("Điểm xếp hạng thể hiện mức độ phù hợp của bằng chứng. Không thể diễn giải điểm này thành xác suất. "
                 "Hãy đối chiếu chỉ số ở mục Chất lượng dữ liệu quanh lúc phát hiện sự cố.")
    return lines
