"""Rebuild every paper figure and scenario ledger from the versioned benchmark outputs."""
import csv
import json
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
FIG = HERE / "figures"
FIG.mkdir(exist_ok=True)
S6 = ROOT / "reports/sprint6"
with (S6 / "bench_all.csv").open(encoding="utf-8") as f:
    rows = list(csv.DictReader(f))
limits = json.loads((S6 / "scalability.json").read_text())
rca = json.loads((S6 / "rca_eval.json").read_text())
plt.rcParams.update({"font.size": 10, "pdf.fonttype": 42, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.grid": True, "grid.alpha": .22})
BLUE, GOLD = "#155a74", "#b75b16"


def save(fig, name):
    fig.savefig(FIG / f"{name}.pdf", bbox_inches="tight", metadata={"CreationDate": None})
    plt.close(fig)


def flow(name, stages, texts):
    fig, ax = plt.subplots(figsize=(9, 1.65))
    ax.set(xlim=(0, len(stages)), ylim=(0, 1))
    ax.axis("off")
    for i, (stage, text) in enumerate(zip(stages, texts)):
        ax.text(i + .5, .75, stage, ha="center", va="center", color=BLUE,
                weight="bold", bbox=dict(boxstyle="round,pad=.45", fc="#edf6f9", ec=BLUE))
        ax.text(i + .5, .22, text, ha="center", va="center", fontsize=9)
        if name != "related" and i + 1 < len(stages):
            ax.annotate("", xy=(i+1.12, .75), xytext=(i+.88, .75),
                        arrowprops=dict(arrowstyle="->", color=GOLD))
    save(fig, name)


flow("architecture", ["Exchanges", "Kafka", "Spark / Iceberg", "Trino"],
     ["Crypto streams\nand HOSE polling", "Validated topics\nand dead letters",
      "Bronze then\nSilver and Gold", "SQL access\nand reconciliation"])
flow("observability", ["Measurements", "Detection", "Diagnosis", "Review"],
     ["Collector and\nmetric store", "C1 with peer prices\nC2 with official file",
      "Incident evidence\nand ranked assets", "Read-only views\nand operator checks"])
flow("protocol", ["Capture", "Inject", "Detect", "Score"],
     ["Retain arrival order\nand native clocks", "Change one stream\nkeep peers intact",
      "Use frozen rules\nand past observations", "Match source, asset\nand time interval"])
flow("limitations", ["Short capture", "Reused windows", "Dependent trials", "Narrow inference"],
     ["One main trading day", "Multiple scenarios\nshare market context",
      "Scenario intervals\nare conditional", "Independent days\nneeded for acceptance"])
flow("conclusion", ["Collect", "Validate", "Reconcile", "Evaluate"],
     ["Continuous days\nwith heartbeats", "Clock quality\nand file coverage",
      "Checksum-verified\nD+1 references", "Locked parameters\nand blinded RCA"])
flow("related", ["Dataflow", "BOCPD", "BARO", "RCD"],
     ["Time semantics", "Run-length posterior", "Metric change ranking", "Local causal discovery"])

fig, ax = plt.subplots(figsize=(7.4, 2.7))
for key, label, color in [("features_s","Feature collection",BLUE),("detectors_s","Detection",GOLD)]:
    ax.plot([r["symbols"] for r in limits], [r[key] for r in limits], marker="o",
            label=label, color=color)
ax.set(yscale="log", xticks=[10,100,500], xlabel="Symbols in three minutes of replay",
       ylabel="Processing time (s, log scale)")
ax.legend()
save(fig,"scalability")

names = {
 "FT01": ("Silent feed", "After an adapter stops publishing, packet-level checks have no new envelope to examine. Source age and missing observations provide evidence. A quiet market can also have long inter-trade gaps. The SLO must account for scheduled breaks on HOSE."),
 "FT02": ("Partial volume loss", "Dropping a fraction of trades reduces throughput, yet an ordinarily quiet interval can produce the same observation. Missing identifiers give complementary evidence. Only the official set for the same exchange, instrument and UTC interval can establish which trades are absent."),
 "FT03": ("Duplicate events", "A repeated event identity increases raw message count without increasing unique trades. Deduplication in Silver protects aggregates while erasing the chronology needed to establish how the duplicate arrived. The raw layer preserves that evidence."),
 "FT04": ("History replay", "A reconnect or application replay can resend a valid trade far outside its original minute. Row schemas may validate every event. Event timestamps, arrival order and previously seen trade identifiers jointly reveal the episode."),
 "FT05": ("Late or out-of-order trades", "A stream may contain exactly the expected identifier set while arriving too late to contribute to a timely bar. Set reconciliation alone therefore misses part of the problem. Event/ingest delays and arrival-order evidence complement the daily check."),
 "FT06": ("Clock skew", "Shifting the collector clock changes measured freshness even with complete, correctly priced data. Compare measured offsets across the transition before interpreting a delay as a transport fault. The held-out miss makes this a priority for a longer evaluation."),
 "FT07": ("Schema drift", "A field rename changes the semantic interface while the transport can remain healthy. A source-specific contract can localize the first invalid boundary. Downstream row counts alone cannot distinguish invalid input redirected to dead letters from missing upstream messages."),
 "FT08": ("Type or precision error", "An invalid price representation can trigger a schema or cross-field check. A syntactically valid representation with incorrect magnitude may instead appear as a cross-source residual. The first responding detector can differ across variants of this fault."),
 "FT09": ("Price unit anomaly", "A multiplicative price error can preserve volume and cadence while invalidating a bar. Comparison with independently observed prices makes a large scale change visible. This case establishes sensitivity to a conspicuous corruption; it does not estimate sensitivity to small valuation errors."),
 "FT10": ("Cross-source mismatch", "A relative shift can develop while each exchange continues trading. Interpreting the residual requires mapping the same economic asset on each venue and accounting for quote currency and usual spread."),
 "FT12": ("Null-price spike", "Missing prices invalidate subsequent value aggregation even while event counts remain plausible. A field-level signal can identify the ingest boundary and retain a count of malformed observations. The score counts incidents rather than individual null values."),
 "control": ("Control windows", "A control has no injected incident. Its stream can still contain real network jitter, reconnect duplicates or clock artifacts. A warning in such a window contributes to the benchmark false-alert measure even if it describes an operationally relevant observation.")
}
groups = defaultdict(list)
for row in rows:
    groups[row["fault_type"].split("_")[0]].append(row)

ledger = []
for key, group in groups.items():
    title, explanation = names[key]
    fig, (ax, bx) = plt.subplots(2, 1, figsize=(8.1,3.5), sharex=True, constrained_layout=True)
    x = list(range(len(group)))
    colors = [BLUE if r["split"]=="tuning" else GOLD for r in group]
    for i, row in enumerate(group):
        if row["mttd_seconds"]:
            ax.scatter(i, float(row["mttd_seconds"]), color=colors[i], s=34)
        elif key != "control":
            ax.text(i, .08, "miss", transform=ax.get_xaxis_transform(), rotation=45, ha="center", fontsize=7)
    if key == "control":
        ax.bar(x,[int(r["alerts"]) for r in group], color=colors)
        ax.set_ylabel("All alerts")
    else:
        ax.set_ylabel("Detection lag (s)")
    bx.bar(x,[int(r["false_alert_minutes"]) for r in group], color=colors)
    bx.set_ylabel("False-alert minutes")
    bx.set_xticks(x, [r["scenario_id"].split("_")[0] for r in group], rotation=45, fontsize=8)
    bx.set_xlabel("Scenario ID (blue = tuning, orange = held-out)")
    save(fig,key)
    ledger.extend([r"\clearpage", rf"\subsection{{{title}}}", explanation, r"\par\medskip",
                   rf"\includegraphics[width=.92\linewidth]{{figures/{key}.pdf}}", r"\par\smallskip",
                   r"{\small\centering\begin{tabular}{lllr r r r}\toprule",
                   r"ID & Split & Market & Affected & Alerts & Matched & False min.\\\midrule"])
    for r in group:
        ledger.append(" & ".join([r["scenario_id"].split("_")[0],r["split"],r["source"]+" "+r["symbol"],
                                  r["affected_records"],r["alerts"],r["matched_alerts"],r["false_alert_minutes"]])+r"\\")
    ledger.append(r"\bottomrule\end{tabular}\par}")
    eval_rows=[r for r in group if r["split"]=="eval"]
    clean=sum(int(r["false_alert_minutes"])==0 for r in eval_rows)
    if key!="control":
        hits=sum(r["detected"]=="True" for r in eval_rows)
        ledger.append(f"On the held-out split, {hits} of {len(eval_rows)} incidents were detected. "
                      f"{clean} held-out windows had zero false-alert minutes. "
                      "The chart preserves misses separately from measured lags.")
    else:
        ledger.append(f"Of {len(eval_rows)} evaluation controls, {clean} recorded zero false-alert minutes. "
                      "The denominator here is observation windows; several share the same underlying capture.")
(HERE/"scenario-atlas.tex").write_text("\n".join(ledger)+"\n",encoding="utf-8")
