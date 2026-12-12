"""Rebuild Sprint 8 evidence from archived outcomes and a paired synthetic replay."""
import argparse
import csv
import hashlib
import json
import random
from pathlib import Path
from statistics import fmean

from evaluation.bench.sprint8_fixture import by_fault, fixture_scale, fixture_trials

ROOT = Path(__file__).resolve().parents[2]
ARCHIVE = ROOT / "reports/sprint6"
OUT = ROOT / "reports/sprint8"
SOURCE_SHA = "12bb1ffd2f1cd768cac1ca0cf0b0f0994122d159"
METHODS = ("heuristic", "baro", "rcd", "hybrid")


def load(name):
    return json.loads((ARCHIVE / name).read_bytes())


def detector_rate(rows):
    controls = [r for r in rows if not r["is_incident"]]
    hours = sum(r["window_hours"] for r in controls)
    result = []
    for name in ("zscore_single", "cross_source_c1"):
        alarms = sum(r["false_alert_detectors"].get(name, 0) for r in controls)
        result.append({"detector": name, "control_scenarios": len(controls), "scenario_hours": hours,
                       "alerts": alarms, "alerts_per_24_scenario_hours": round(alarms*24/hours, 4)})
    return result


def route(rows, suppressed):
    controls = [r for r in rows if not r["is_incident"]]
    incidents = [r for r in rows if r["is_incident"]]
    hits = sum(any(d != suppressed for d in r["detectors_matched"]) for r in incidents)
    pages = sum(n for r in controls for d, n in r["false_alert_detectors"].items() if d != suppressed)
    hours = sum(r["window_hours"] for r in controls)
    return {"suppressed": suppressed or "none", "detected": hits, "incidents": len(incidents),
            "recall": round(hits/len(incidents), 4), "control_pages": pages,
            "pages_per_24_scenario_hours": round(24*pages/hours, 4)}


def routing(tuning, evaluation):
    # All policies are fixed before scoring. Choose the fewest control pages at >=90% recall.
    training = [route(tuning, d) for d in (None, "historical_bounds", "rule_threshold", "zscore_single")]
    feasible = [p for p in training if p["recall"] >= .90]
    best = min(feasible, key=lambda p: (p["control_pages"], -p["detected"], p["suppressed"] != "none"))
    # Show the best alternative even when the recall constraint selects the original.
    alt = min(training[1:], key=lambda p: (p["control_pages"], -p["detected"]))
    candidates = dict.fromkeys(["none", best["suppressed"], alt["suppressed"]])
    return [{**p, "split": "tuning", "selected": p["suppressed"] == best["suppressed"]} for p in training] + [
        {**route(evaluation, d), "split": "eval", "selected": d == best["suppressed"]} for d in candidates]


def metric_row(scope, subset, method, n, credits):
    fields = ("ac1", "ac3", "avg5")
    row = dict(scope=scope, subset=subset, method=method, n=n,
               status="measured" if credits is not None else "not_run")
    scores = [[r[0], r[2], fmean(r)] for r in credits] if credits else []
    means = [round(fmean(col), 5) for col in zip(*scores)] if scores else [None]*3
    row.update(zip(fields, means))
    rng = random.Random(20261207)
    samples = [[] for _ in fields]
    if n >= 20 and scores:
        for _ in range(2000):
            draw = rng.choices(scores, k=n)
            for dist, col in zip(samples, zip(*draw)):
                dist.append(fmean(col))
    for field, dist in zip(fields, samples):
        dist.sort()
        row[field+"_ci_low"] = round(dist[49], 5) if dist else None
        row[field+"_ci_high"] = round(dist[1949], 5) if dist else None
    return row


def rca_table(archive, synthetic):
    hard = {r["scenario_id"] for r in archive if len(r.get("heuristic", {}).get("candidates", [])) > 1}
    rows = []
    for scope, data in (("capture_preliminary", archive), ("synthetic_BTC_fixture", synthetic)):
        for subset in ("all_incidents", "archived_hard_ids"):
            records = [r for r in data if subset == "all_incidents" or r["scenario_id"] in hard]
            for method in (*METHODS, "llm"):
                credits = None
                if scope == "capture_preliminary" and method == "heuristic":
                    credits = [[float(r["truth"] in r.get("heuristic", {}).get("candidates", [])[:k])
                                for k in range(1, 6)] for r in records]
                if scope == "synthetic_BTC_fixture" and method in METHODS:
                    credits = [r["methods"].get(method, [0.]*5) for r in records]
                rows.append(metric_row(scope, subset, method, len(records), credits))
    return rows


def table(rows, fields):
    return "\n".join(["| " + " | ".join(fields) + " |", "|" + "---|"*len(fields)] +
                     ["| " + " | ".join("—" if r[k] is None else str(r[k]) for k in fields) + " |" for r in rows])


def build(trials, scale_fixture):
    archive = load("bench_all.json")["results"]
    training = [r for r in archive if r["split"] == "tuning"]
    testing = [r for r in archive if r["split"] == "eval"]
    rq2_trials, rq3_trials = trials
    scale = [{**r, "collector_wall_s_per_minute": round(r["features_s"]/3, 3),
              "cpu_percent_measured": None, "kafka_bronze_latency_s": None} for r in load("scalability.json")]
    return dict(rq1=detector_rate(testing), rq2=by_fault(rq2_trials), rq2_trials=rq2_trials,
                rq3=rca_table(load("rca_eval.json")["rows"], rq3_trials), rq3_fixture_trials=rq3_trials,
                routing=routing(training, testing), scalability=scale, scalability_fixture=scale_fixture)


def report(data, config_hash):
    return f"""# Sprint 8 · Kết quả thực nghiệm

Chạy `make sprint8-results` từ thư mục gốc. Có thể chạy trực tiếp `python -m evaluation.bench.sprint8_results`. Đầu vào S6 nằm trong `reports/sprint6/`, commit lưu kết quả `{SOURCE_SHA}`. SHA-256 của nội dung `config/detectors.yaml` (chuẩn hóa LF) là `{config_hash}`. Các bảng CSV và dữ liệu theo từng kịch bản nằm trong `reports/sprint8/`.

## RQ1 · Cảnh báo giả

{table(data['rq1'], ['detector','control_scenarios','scenario_hours','alerts','alerts_per_24_scenario_hours'])}

Sơ bộ trên các cửa sổ đối chứng của tập eval từ capture ngắn 25–26/11. Mẫu số là tổng thời lượng các kịch bản, có thể trùng giờ thực. Hai detector đều có 0 cảnh báo trên mẫu đối chứng này nên tỷ lệ giảm tương đối không xác định. Z-score đóng băng chỉ theo dõi số giao dịch; C1 theo dõi độ lệch giá liên sàn. Chưa có so sánh cùng tín hiệu giá qua nhiều ngày thị trường biến động.

## RQ2 · Đối soát stream–batch

{table(data['rq2'], ['fault','method','n','detected','recall','median_s','p95_s'])}

**Benchmark tiêm lỗi trên fixture BTC tổng hợp.** Cùng stream và tham số tiêm từ các recipe eval ở hai nhánh; ánh xạ nguồn về Binance để có đối chứng batch. Đối chứng là bản ghi nguyên vẹn trước tiêm. Baseline dùng z-score khối lượng và lợi suất từng nguồn (cùng ngưỡng z đóng băng), lịch sử độ trễ, quy tắc freshness và contract của S6. Đồ thị lineage của fixture cố định; thí nghiệm không tiêm lỗi job hoặc đo độ tươi bảng thật. Kết quả phản ánh baseline năm trụ cột trong điều kiện này. Nhánh batch gọi `reconcile_symbol`, so khớp ID, giá, lượng và event time. Status batch bỏ qua ingest time và khử trùng ID trước so khớp. Bởi vậy lỗi trùng hoặc trễ chỉ ở khâu nhận có thể không đổi kết quả cuối ngày. Median và p95 (nearest rank) chỉ trên ca được phát hiện. Độ trễ batch là **mô phỏng** lịch 05:00 UTC D+1; M3 production chưa đo.

## RQ3 · Xếp hạng nguyên nhân

{table(data['rq3'], ['scope','subset','method','n','status','ac1','ac3','avg5'])}

Tính trên mọi sự cố của từng nhóm, ca bỏ sót nhận 0. Mỗi sự cố có một đáp án; Avg@5 lấy trung bình hit@1…5. File CSV cung cấp khoảng percentile 95% từ 2.000 lần bootstrap theo kịch bản, seed 20261207, chỉ khi n ≥ 20. Khoảng này mô tả biến thiên trong bộ recipe cố định, các cửa sổ capture chồng lấn và cùng thị trường nên không diễn giải là khoảng tin cậy cho ngày vận hành mới.

Capture lưu thứ hạng heuristic, thiếu chuỗi metric cho BARO/RCD/hybrid. Hàng tổng hợp chạy lại 44 recipe, giữ nguồn, loại lỗi, cường độ, thời lượng và seed; dùng cùng một cửa sổ BTC tổng hợp ba sàn thay cho ngày và mã trong capture. Nhóm 9 ID là giao với danh sách khó của lần đo cũ; độ khó thực tế của chín bản mô phỏng có thể khác. Chẩn đoán neo vào cảnh báo đúng nguồn đầu tiên theo giao thức S6 (có dùng đáp án khi xác định cửa sổ), xem [-15,+5] phút. Có tối đa ba nguồn có metric, vì vậy AC@3 cao cung cấp rất ít thông tin. LLM thật chưa chạy.

## NFR-03 · Giảm báo giả

{table(data['routing'], ['split','suppressed','selected','detected','incidents','recall','control_pages','pages_per_24_scenario_hours'])}

Thử đổi chính sách gửi thông báo, không sửa detector. Mỗi cảnh báo được giữ là một thông báo. Chọn trên tuning chính sách ít thông báo sai nhất với recall ≥ 90%, ưu tiên recall và chính sách gốc nếu hòa. Đóng băng lựa chọn trước khi áp lên eval. Bảng eval cũng giữ đối chứng gốc và phương án ít thông báo nhất trên tuning để thấy phần recall đánh đổi. Mục tiêu ≤ 1 báo giả/ngày biến động chưa đạt. Số thông báo khác đơn vị với số phút có báo giả trong báo cáo S6.

## Khả năng mở rộng

{table(data['scalability'], ['symbols','events','replay_eps','features_s','detectors_s','processing_s_per_data_minute','detector_peak_ram_mb','cpu_percent_measured'])}

Đo lưu từ S6 trên ba phút replay DryRunSink, nhân bản mã tổng hợp. RAM là đỉnh allocation ghi bởi harness. Với 500 mã, dựng metric chiếm 118,39 giây trong 180 giây dữ liệu, tương đương 65,8% ngân sách thời gian. Đây là tỷ lệ wall time; CPU hệ điều hành và độ trễ Kafka → Bronze chưa đo. Có thể chia collector theo nguồn và hợp nhất cửa sổ theo event time trước C1; cần đo skew và độ trễ của nguồn chậm nhất. Các kết quả lưu có trước bản sửa replay `8384797`.

### Đo bổ sung trên fixture ba phút

{table(data['scalability_fixture'], ['symbols','events','replay_eps','features_s','detectors_s','detector_peak_ram_mb','one_core_cpu_pct'])}

Cùng harness, fixture BTC phát giao dịch ở ba sàn mỗi ba giây. CPU tính từ process time / wall time trong toàn bộ lời gọi benchmark, quy đổi theo một lõi; thời gian, thông lượng và CPU thay đổi theo máy. RAM trong bảng là allocation Python lúc dựng metric và chạy detector, không phải RSS của stack.
"""


def write(data, out, doc):
    out.mkdir(parents=True, exist_ok=True)
    doc.parent.mkdir(parents=True, exist_ok=True)
    config = (ROOT / "config/detectors.yaml").read_text(encoding="utf8")
    digest = hashlib.sha256(config.encode()).hexdigest()
    artifact = {"source_commit": SOURCE_SHA, "detector_sha256_lf": digest, **data}
    (out/"results.json").write_text(json.dumps(artifact, ensure_ascii=False, indent=2)+"\n", encoding="utf8")
    for name in ("rq1", "rq2", "rq2_trials", "rq3", "routing", "scalability", "scalability_fixture"):
        rows = data[name]
        with (out/(name+".csv")).open("w", newline="", encoding="utf8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    doc.write_text(report(data, digest), encoding="utf8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=OUT)
    parser.add_argument("--doc", type=Path, default=ROOT/"docs/sprint8/results.md")
    args = parser.parse_args()
    write(build(fixture_trials(), fixture_scale()), args.out, args.doc)
