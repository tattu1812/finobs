"""Sinh docs/sprint6/results.md từ reports/sprint6/*.json (EV-5, Sprint 6).

Số trong tài liệu luôn lấy từ file kết quả, không gõ tay:
    python evaluation/bench/report_sprint6.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REPORTS = ROOT / "reports" / "sprint6"
OUT = ROOT / "docs" / "sprint6" / "results.md"
TARGETS = ROOT / "docs" / "sprint5" / "targets-m2-m6.md"

FAULT_VI = {
    "FT01_stale_feed": "feed đứng", "FT02_volume_loss": "mất tin", "FT03_duplicate_events": "trùng tin",
    "FT04_history_replay": "phát lại lịch sử", "FT05_late_out_of_order": "trễ / đảo thứ tự",
    "FT06_clock_skew": "lệch đồng hồ", "FT07_schema_drift": "đổi schema", "FT08_type_precision": "sai kiểu / độ chính xác",
    "FT09_value_anomaly": "giá x1000", "FT10_cross_source_mismatch": "lệch giữa các sàn", "FT12_null_spike": "giá rỗng",
}


def _load(name: str) -> dict | None:
    path = REPORTS / name
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


def _pct(x) -> str:
    return "—" if x is None else f"{100 * x:.1f} %"


def _num(x, unit: str = "") -> str:
    return "—" if x is None else f"{x:g}{unit}"


def split_table(summary: dict) -> list[str]:
    lines = ["| Chỉ số | Tuning | Eval |", "|---|---|---|"]
    t, e = summary["splits"].get("tuning", {}), summary["splits"].get("eval", {})
    rows = [
        ("Kịch bản (sự cố / đối chứng)", lambda s: f"{s.get('scenarios', '—')} ({s.get('incidents', '—')} / {s.get('controls', '—')})"),
        ("**Recall** (sự cố phát hiện được)", lambda s: f"{s.get('detected', '—')}/{s.get('incidents', '—')} = {_pct(s.get('recall'))}"),
        ("**MTTD** trung vị / trung bình / p90", lambda s: f"{_num(s.get('mttd_median_s'), ' s')} / {_num(s.get('mttd_mean_s'), ' s')} / {_num(s.get('mttd_p90_s'), ' s')}"),
        ("Độ chính xác theo cảnh báo", lambda s: _pct(s.get("alert_precision"))),
        ("Kịch bản có ít nhất 1 báo giả", lambda s: f"{s.get('scenarios_with_false_alert', '—')}/{s.get('scenarios', '—')}"),
        ("Phút báo giả / giờ dữ liệu (mọi kịch bản)", lambda s: _num(s.get("false_alert_minutes_per_hour"))),
        ("**Đối chứng có báo giả**", lambda s: f"{s.get('controls_with_false_alert', '—')}/{s.get('controls', '—')}"),
        ("Phút báo giả / giờ trên đối chứng", lambda s: _num(s.get("control_false_alert_minutes_per_hour"))),
    ]
    for label, fn in rows:
        lines.append(f"| {label} | {fn(t) if t else '—'} | {fn(e) if e else '—'} |")
    return lines


def fault_table(summary: dict, split: str) -> list[str]:
    s = summary["splits"].get(split)
    if not s:
        return []
    lines = [f"| Loại lỗi ({split}) | Phát hiện | Recall | MTTD trung vị | Detector bắt đầu tiên |", "|---|---|---|---|---|"]
    for ft, v in s["by_fault_type"].items():
        first = ", ".join(f"{k} ({n})" for k, n in sorted(v["first_detectors"].items(), key=lambda kv: -kv[1])) or "—"
        lines.append(f"| `{ft}` {FAULT_VI.get(ft, '')} | {v['detected']}/{v['n']} | {_pct(v['recall'])} | "
                     f"{_num(v['mttd_median_s'], ' s')} | {first} |")
    return lines


def main() -> int:
    untuned = _load("bench_all_untuned.json")
    tuned = _load("bench_all.json")
    rca = _load("rca_eval.json")
    scal = _load("scalability.json")
    tuning_log = _load("tuning_log.json")
    if tuned is None:
        print("thiếu reports/sprint6/bench_all.json: chạy run_sprint6_eval.py --split all sau khi tune", file=sys.stderr)
        return 1

    L = ["# Kết quả Sprint 6 — FinObs-Bench trên dữ liệu thật (SƠ BỘ)", "",
         "> Sinh tự động bởi `evaluation/bench/report_sprint6.py` từ `reports/sprint6/*.json`. **Sơ bộ**: dữ liệu là "
         f"{tuned['data_period']}. Số chính thức cần đợt thu 14 ngày (docs/sprint6/summary.md).", "",
         "## 1. Phát hiện (M2, M4) — tham số đã đóng băng", "",
         f"Cấu hình: `config/detectors.yaml`, đóng băng lúc `{tuned.get('config_frozen_at')}` "
         "(chọn **chỉ** trên tập tuning). Cảnh báo ở sàn khác hoặc ngoài [bắt đầu lỗi, kết thúc + 300 s] đều là báo giả.", ""]
    L += split_table(tuned)
    L += ["", "### Theo loại lỗi (tập eval)", ""] + fault_table(tuned, "eval")
    det = tuned["splits"].get("eval", {}).get("false_alert_detectors") or {}
    if det:
        L += ["", "Báo giả trên tập eval theo detector (số cảnh báo): "
              + ", ".join(f"`{k}` {v}" for k, v in sorted(det.items(), key=lambda kv: -kv[1])) + "."]
    if untuned:
        u, t = untuned["splits"].get("tuning", {}), tuned["splits"].get("tuning", {})
        L += ["", "## 2. Tuning (chỉ tập tuning)", "",
              "| | Trước tuning | Sau tuning |", "|---|---|---|",
              f"| Recall tuning | {_pct(u.get('recall'))} | {_pct(t.get('recall'))} |",
              f"| Kịch bản tuning có báo giả | {u.get('scenarios_with_false_alert')}/{u.get('scenarios')} | "
              f"{t.get('scenarios_with_false_alert')}/{t.get('scenarios')} |",
              f"| Recall eval (để tham khảo, KHÔNG dùng để chọn) | {_pct(untuned['splits'].get('eval', {}).get('recall'))} | "
              f"{_pct(tuned['splits'].get('eval', {}).get('recall'))} |"]
        if tuning_log:
            changed = [f"`{e['param']}` = {e['value']}" for e in tuning_log if e.get("param")]
            L += ["", "Tham số tuning đã đổi (theo thứ tự): " + (", ".join(changed) if changed else "không đổi") + "."]
    if rca:
        h, a = rca["heuristic"], rca["agent"]
        L += ["", "## 3. Chẩn đoán nguyên nhân gốc (M5, M6) — tập eval", "",
              "| Bộ chẩn đoán | AC@1 | AC@3 | AC@1 tính cả sự cố bỏ sót | MTTDiag trung vị | Bằng chứng hợp lệ (M6) |",
              "|---|---|---|---|---|---|",
              f"| Heuristic lineage | {_pct(h['ac1_on_detected'])} | {_pct(h['ac3_on_detected'])} | {_pct(h['ac1_end_to_end'])} | "
              f"{_num(h['mttdiag_median_s'], ' s')} | không áp dụng |"]
        if a.get("status") == "run":
            L.append(f"| Agent LLM ({a['runs_per_scenario']} lần/kịch bản) | {_pct(a['ac1'])} | {_pct(a['ac3'])} | — | "
                     f"{_num(a['mttdiag_median_s'], ' s')} | {_pct(a['evidence_grounded_rate'])} |")
        else:
            L.append("| Agent LLM | chưa đo | chưa đo | — | — | — |")
            L += ["", f"> {a.get('reason')}"]
        L += ["", f"Sự cố eval: {rca['incidents']}, phát hiện được: {rca['detected']}. Bộ chẩn đoán thấy mọi cảnh báo "
              "trong [t − 15 phút, t + 5 phút] quanh cảnh báo khớp đầu tiên, kể cả báo giả ở sàn khác.", "",
              "**Đọc đúng các con số này:**", "",
              f"- Chỉ có {h.get('max_candidates', 3)} ứng viên (`raw.<sàn>.trade` của 3 sàn), nên **AC@3 = 100 % là tầm "
              "thường**, không nói lên chất lượng chẩn đoán.",
              f"- {h.get('single_candidate_incidents')} / {rca['detected']} sự cố chỉ có đúng sàn bị lỗi phát cảnh báo: một "
              "ứng viên, heuristic không thể sai.",
              f"- Ở **{h.get('multi_candidate_incidents')} ca khó** (có cảnh báo ở sàn khác cùng cửa sổ), heuristic chỉ đúng "
              f"**AC@1 = {_pct(h.get('ac1_multi_candidate'))}**: các cảnh báo cùng phút nên hoà điểm, thứ tự bị phá theo tên "
              "(binance < coinbase < kraken). Đây là chỗ cần agent LLM (đọc metric, so chéo) hoặc heuristic tốt hơn."]
    if scal:
        L += ["", "## 4. Thử mở rộng (PL-6)", "",
              "| Số mã | Sự kiện | Replay (sự kiện/s) | Dựng metric từ bản ghi (s) | Chạy detector (s) | "
              "Tổng / phút dữ liệu | RAM |", "|---|---|---|---|---|---|---|"]
        for r in scal:
            L.append(f"| {r['symbols']} | {r['events']} | {r['replay_eps']} | {r['features_s']} | {r['detectors_s']} | "
                     f"{r['processing_s_per_data_minute']} s | {r['detector_peak_ram_mb']} MB |")
        big = scal[-1]
        minutes = round((big["features_s"] + big["detectors_s"]) / max(big["processing_s_per_data_minute"], 1e-9))
        L += ["", f"- **detector-runner** (đọc metric đã tính sẵn trong metric store) chỉ tốn phần *chạy detector*: "
              f"{big['detectors_s']} s cho {minutes} phút dữ liệu của {big['symbols']} mã, dư sức chạy mỗi 60 s.",
              f"- Phần nặng là **dựng metric từ bản ghi** (việc của collector, Python thuần): {big['processing_s_per_data_minute']} s "
              f"mỗi phút dữ liệu ở {big['symbols']} mã, tức ~{round(100 * big['processing_s_per_data_minute'] / 60)} % công suất "
              "một lõi — sát giới hạn; trên 500 mã cần chia collector theo nguồn hoặc tính trong Spark.",
              "- Chưa đo độ trễ Kafka -> bronze (cần stack đầy đủ trên máy không thu)."]
    L += ["", "## 5. So với mục tiêu Sprint 5 ([targets-m2-m6.md](../sprint5/targets-m2-m6.md))", ""]
    e = tuned["splits"].get("eval", {})
    L += ["| Chỉ số | Mục tiêu | Đo được (eval, sơ bộ) | Đạt? |", "|---|---|---|---|",
          f"| M2 recall | >= 90 % | {_pct(e.get('recall'))} | {'đạt' if (e.get('recall') or 0) >= 0.9 else 'chưa'} |",
          f"| M2 báo giả | <= 1 / ngày biến động | {_num(e.get('control_false_alert_minutes_per_hour'))} phút báo giả / giờ trên đối chứng "
          f"(~{_num(round((e.get('control_false_alert_minutes_per_hour') or 0) * 24, 1))} / ngày) | "
          f"{'đạt' if (e.get('control_false_alert_minutes_per_hour') or 0) * 24 <= 1 else 'chưa'} |",
          f"| M4 MTTD | <= 120 s | trung vị {_num(e.get('mttd_median_s'), ' s')}, p90 {_num(e.get('mttd_p90_s'), ' s')} | "
          f"{'đạt' if (e.get('mttd_median_s') or 1e9) <= 120 else 'chưa'} (trung vị) |"]
    if rca:
        h = rca["heuristic"]
        L.append(f"| M5 AC@3 | >= 80 % | heuristic AC@3 {_pct(h['ac3_on_detected'])} nhưng tầm thường (chỉ 3 ứng viên); "
                 f"AC@1 ca khó {_pct(h.get('ac1_multi_candidate'))}; agent chưa đo | chưa kết luận |")
        L.append("| M6 bằng chứng | 100 % | agent chưa đo (verifier đã có test) | chưa đo |")
    L.append("| M3 gap / D+1 | < 60 s, 100 % ngày | chưa đo trên dữ liệu thật (cần đợt thu 14 ngày + file chính thức) | chưa đo |")
    OUT.write_text("\n".join(L) + "\n", encoding="utf-8")
    print(f"đã ghi {OUT.relative_to(ROOT)}")
    TEX.write_text(latex_results(tuned, untuned, rca), encoding="utf-8")
    print(f"đã ghi {TEX.relative_to(ROOT)}")
    return 0


TEX = ROOT / "docs" / "report" / "drafts" / "04_results.tex"
FAULT_EN = {
    "FT01_stale_feed": "Stale feed", "FT02_volume_loss": "Volume loss", "FT03_duplicate_events": "Duplicates",
    "FT04_history_replay": "History replay", "FT05_late_out_of_order": "Late / out-of-order",
    "FT06_clock_skew": "Clock skew", "FT07_schema_drift": "Schema drift", "FT08_type_precision": "Type / precision",
    "FT09_value_anomaly": "Value anomaly ($\\times$1000)", "FT10_cross_source_mismatch": "Cross-source mismatch",
    "FT12_null_spike": "Null spike",
}
DET_EN = {"rule_threshold": "rules", "cross_source_c1": "C1", "zscore_single": "z-score",
          "historical_bounds": "bounds"}


def _tp(x) -> str:
    return "--" if x is None else f"{100 * x:.1f}\\,\\%"


def _tn(x, unit: str = "") -> str:
    return "--" if x is None else f"{x:g}{unit}"


def latex_results(tuned: dict, untuned: dict | None, rca: dict | None) -> str:
    t, e = tuned["splits"].get("tuning", {}), tuned["splits"].get("eval", {})
    L = ["% GENERATED by evaluation/bench/report_sprint6.py from reports/sprint6/*.json — do not edit by hand.",
         "% Preliminary: one trading day of real data (see 05_limitations.tex).", "",
         "\\section{Results}", "\\label{sec:results}", "",
         "All numbers are preliminary: they come from one day of real trades (Section~\\ref{sec:experiments}).",
         f"Detector parameters were frozen at {tuned.get('config_frozen_at')} after tuning on the tuning split only.", "",
         "\\subsection{Detection}", "",
         "\\begin{table}[t]", "\\centering", "\\caption{Detection on FinObs-Bench (real data, frozen parameters).}",
         "\\label{tab:detection}", "\\begin{tabular}{lrr}", "\\toprule", " & Tuning & Evaluation \\\\", "\\midrule"]
    rows = [
        ("Scenarios (incidents / controls)", lambda s: f"{s['scenarios']} ({s['incidents']} / {s['controls']})"),
        ("Recall", lambda s: f"{s['detected']}/{s['incidents']} ({_tp(s['recall'])})"),
        ("MTTD median / p90 (s)", lambda s: f"{_tn(s['mttd_median_s'])} / {_tn(s['mttd_p90_s'])}"),
        ("Alert precision", lambda s: _tp(s["alert_precision"])),
        ("Scenarios with a false alert", lambda s: f"{s['scenarios_with_false_alert']}/{s['scenarios']}"),
        ("False-alert minutes per hour", lambda s: _tn(s["false_alert_minutes_per_hour"])),
        ("Controls with a false alert", lambda s: f"{s['controls_with_false_alert']}/{s['controls']}"),
    ]
    for label, fn in rows:
        L.append(f"{label} & {fn(t) if t else '--'} & {fn(e) if e else '--'} \\\\")
    L += ["\\bottomrule", "\\end{tabular}", "\\end{table}", ""]
    if e.get("by_fault_type"):
        L += ["\\begin{table}[t]", "\\centering", "\\caption{Evaluation split by fault type.}", "\\label{tab:faults}",
              "\\begin{tabular}{lrrl}", "\\toprule", "Fault & Detected & MTTD med. (s) & First detector \\\\", "\\midrule"]
        for ft, v in e["by_fault_type"].items():
            first = ", ".join(f"{DET_EN.get(k, k)} ({n})" for k, n in sorted(v["first_detectors"].items(), key=lambda kv: -kv[1]))
            L.append(f"{FAULT_EN.get(ft, ft)} & {v['detected']}/{v['n']} & {_tn(v['mttd_median_s'])} & {first or '--'} \\\\")
        L += ["\\bottomrule", "\\end{tabular}", "\\end{table}", ""]
    if untuned:
        ut, ue = untuned["splits"].get("tuning", {}), untuned["splits"].get("eval", {})
        L += ["\\paragraph{Effect of tuning.} With the initial parameters every tuning scenario contained at least one",
              f"false alert ({ut.get('scenarios_with_false_alert')}/{ut.get('scenarios')}; "
              f"{_tn(ut.get('false_alert_minutes_per_hour'))} false-alert minutes per hour), almost all from the z-score",
              "detector on ingest delay, which reacts to normal network jitter. After tuning,",
              f"{t.get('scenarios_with_false_alert')}/{t.get('scenarios')} tuning scenarios had a false alert. On the evaluation",
              f"split, which was not used for tuning, recall went from {_tp(ue.get('recall'))} to {_tp(e.get('recall'))} and",
              f"false-alert minutes per hour from {_tn(ue.get('false_alert_minutes_per_hour'))} to "
              f"{_tn(e.get('false_alert_minutes_per_hour'))}.", ""]
    c1_fp = sum((s.get("false_alert_detectors") or {}).get("cross_source_c1", 0) for s in tuned["splits"].values())
    c1_first = sum((v["first_detectors"] or {}).get("cross_source_c1", 0)
                   for s in tuned["splits"].values() for ft, v in s["by_fault_type"].items()
                   if ft in ("FT09_value_anomaly", "FT10_cross_source_mismatch"))
    c1_total = sum(v["n"] for s in tuned["splits"].values() for ft, v in s["by_fault_type"].items()
                   if ft in ("FT09_value_anomaly", "FT10_cross_source_mismatch"))
    L += [f"\\paragraph{{Cross-source detector.}} C1 was the first detector in {c1_first} of the {c1_total} value-anomaly",
          f"and cross-source-mismatch incidents (both splits) and produced {c1_fp} false alerts in all",
          f"{sum(s['scenarios'] for s in tuned['splits'].values())} scenarios.", ""]
    if rca:
        h = rca["heuristic"]
        L += ["\\subsection{Root-cause analysis}", "",
              f"Over the {rca['detected']} detected evaluation incidents, the lineage heuristic ranked the true root-cause",
              f"dataset first in {_tp(h['ac1_on_detected'])} of the cases (end to end, counting missed incidents as",
              f"failures: {_tp(h['ac1_end_to_end'])}). These numbers overstate its quality. Faults are injected at the",
              f"source layer and there are only {h.get('max_candidates', 3)} candidate datasets, so AC@3 is trivially",
              f"{_tp(h['ac3_on_detected'])}; and in {h.get('single_candidate_incidents')} incidents only the faulty exchange",
              "raised an alert, leaving a single candidate. In the",
              f"{h.get('multi_candidate_incidents')} incidents where another exchange also alerted in the same window, the",
              f"heuristic was right in only {_tp(h.get('ac1_multi_candidate'))}: simultaneous alerts tie on every key and the",
              "tie is broken by name. Distinguishing the faulty exchange there needs the evidence the agent can read",
              "(which metric moved, which exchanges agree)."]
        if rca["agent"].get("status") != "run":
            L += ["The LLM agent was not evaluated: no API key was available (Section~\\ref{sec:limitations})."]
        else:
            a = rca["agent"]
            L += [f"The LLM agent ({a['runs_per_scenario']} runs per incident) reached AC@1 {_tp(a['ac1'])}, AC@3 {_tp(a['ac3'])},",
                  f"with {_tp(a['evidence_grounded_rate'])} of conclusions passing the evidence verifier."]
        L.append("")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    raise SystemExit(main())
