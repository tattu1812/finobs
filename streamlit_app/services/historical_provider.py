"""HISTORICAL mode: verified evidence of past runs + the API's stored-report endpoints.

* Incidents, RCA, alerts and trust come from the sanitized E2E-2 evidence
  (``docs/integration/evidence/20261213``), reshaped exactly like the live API would answer.
* ``/pilots``, ``/historical`` and ``/historical/scenarios`` are delegated to the API (they report
  ``mode=historical`` themselves). If the API is down they are DISCONNECTED; nothing is substituted.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import yaml

from streamlit_app.config import REPO_ROOT
from streamlit_app.models import api as m
from streamlit_app.services import evidence
from streamlit_app.services.api_provider import ApiProvider
from streamlit_app.services.data_provider import DataLabel, Result, TimeWindow, unavailable
from streamlit_app.utils.timefmt import parse_ts

RCA_FILE = "e2e-2/rca-results.json"
ORIGIN_RCA = f"evidence {RCA_FILE} (E2E-2 LiveRca output, seed 31)"
ORIGIN_TRUST = "evidence e2e-2/test-results.json → step 'FastAPI live mode' → /sources/trust answer"
RCA_TOP_K = 5  # LiveRca(top_k=5) stored at most 5 candidates per method


class HistoricalProvider:
    key = "historical:e2e-2"
    name = "Báo cáo kiểm thử đã xác minh"
    description = ("Dữ liệu mô phỏng chạy qua hệ thống kiểm thử riêng, kèm báo cáo thí điểm từ API.")

    def __init__(self, reports_api: ApiProvider | None, evidence_dir: Path = evidence.DEFAULT_DIR):
        self.reports_api = reports_api
        self.evidence_dir = evidence_dir
        self.base_url = reports_api.base_url if reports_api else "—"

    # ------------------------------------------------------------------ helpers
    def _result(self, data, origin, note=None) -> Result:
        return Result(data=data, label=DataLabel.HISTORICAL, origin=origin, mode="historical",
                      backend="evidence", note=note)

    def _missing(self, origin: str, exc: Exception) -> Result:
        return unavailable(origin, f"Thiếu tệp kiểm chứng {exc}")

    def capabilities(self) -> dict[str, str | None]:
        no_series = "Đợt kiểm thử chỉ lưu số phép đo theo trạng thái."
        reports = None if self.reports_api else "Chưa kết nối API báo cáo."
        return {"incidents": None, "rca": None, "trust": None, "slo": None, "alerts": None,
                "metrics": no_series, "layer_stats": "Xem bảng đối soát ở trang Luồng dữ liệu.",
                "ohlcv": "Đợt kiểm thử này chưa lưu nến giá.",
                "pipeline_health": "Xem trạng thái các dịch vụ ở trang Luồng dữ liệu.",
                "pilots": reports, "historical": reports}

    def default_window(self) -> TimeWindow:
        start, end = evidence.e2e_window(self.evidence_dir)
        return TimeWindow(parse_ts(start), parse_ts(end))

    # ------------------------------------------------------------------ provider API
    def health(self) -> Result:
        try:
            summary = evidence.e2e_rca(self.evidence_dir)["summary"]
        except evidence.EvidenceMissing as exc:
            return self._missing(ORIGIN_RCA, exc)
        backend = (f"evidence {self.evidence_dir.name}: {summary['incidents']} incidents, "
                   f"{summary['alerts']} alerts")
        return self._result(m.Health(status="evidence", mode="historical", backend=backend), ORIGIN_RCA)

    def incidents(self) -> Result:
        try:
            rows = [m.IncidentSummary(id=i["id"], detected_at=i["detected_at"], detector=i["detector"])
                    for i in evidence.e2e_incidents(self.evidence_dir)]
        except evidence.EvidenceMissing as exc:
            return self._missing(ORIGIN_RCA, exc)
        return self._result(rows, ORIGIN_RCA)

    def incident(self, incident_id: str, k: int = 5) -> Result:
        try:
            rows = evidence.e2e_incidents(self.evidence_dir)
        except evidence.EvidenceMissing as exc:
            return self._missing(ORIGIN_RCA, exc)
        from streamlit_app.services.api_client import ApiError, ErrorKind

        if not 1 <= k <= 50:
            return Result(data=None, label=DataLabel.HISTORICAL, origin=ORIGIN_RCA,
                          error=ApiError(ErrorKind.VALIDATION, "k must be between 1 and 50", 422))
        for row in rows:
            if row["id"] == incident_id:
                inc = m.Incident.model_validate(row)
                inc = inc.model_copy(update={"candidates": [c for c in inc.candidates if c.rank <= k]})
                note = (f"Mỗi phương pháp đã lưu top {RCA_TOP_K} ứng viên, tăng k sẽ không bổ sung kết quả."
                        if k > RCA_TOP_K else None)
                return self._result(inc, ORIGIN_RCA, note)
        return Result(data=None, label=DataLabel.HISTORICAL, origin=ORIGIN_RCA,
                      error=ApiError(ErrorKind.NOT_FOUND, "Unknown incident", 404))

    def trust(self) -> Result:
        try:
            rows = [m.Trust.model_validate(t) for t in evidence.e2e_trust(self.evidence_dir)]
        except evidence.EvidenceMissing as exc:
            return self._missing(ORIGIN_TRUST, exc)
        return self._result(rows, ORIGIN_TRUST)

    def slo(self) -> Result:
        path = REPO_ROOT / "observability/slo/slos.yaml"
        rows = [m.Slo(name=r["name"], target=r["target"], window_days=r["window_days"])
                for r in yaml.safe_load(path.read_text(encoding="utf-8"))["slos"]]
        return Result(data=rows, label=DataLabel.HISTORICAL, origin="observability/slo/slos.yaml (configuration)",
                      mode="historical", backend="config",
                      note="Mục tiêu lấy từ tệp cấu hình của API.")

    def alerts(self, window: TimeWindow, *, detector=None, source=None, symbol=None, severity=None,
               status=None) -> Result:
        try:
            rows = evidence.e2e_alerts(self.evidence_dir)
        except evidence.EvidenceMissing as exc:
            return self._missing(ORIGIN_RCA, exc)
        if status:
            return self._result([], ORIGIN_RCA, "Đợt kiểm thử chưa lưu trạng thái cảnh báo.")
        out = []
        for a in rows:
            ts = parse_ts(a["ts"])
            if not (window.start <= ts < window.end):
                continue
            if any(v and a.get(f) != v for f, v in (("detector", detector), ("source", source),
                                                     ("symbol", symbol), ("severity", severity))):
                continue
            out.append(m.Alert.model_validate(a))
        return self._result(out, ORIGIN_RCA)

    def metrics(self, window: TimeWindow, **_) -> Result:
        return unavailable("evidence", self.capabilities()["metrics"])

    def layer_stats(self, window: TimeWindow, **_) -> Result:
        return unavailable("evidence", self.capabilities()["layer_stats"])

    def ohlcv(self, window: TimeWindow, **_) -> Result:
        return unavailable("evidence", self.capabilities()["ohlcv"])

    def pipeline_health(self, at: datetime | None = None) -> Result:
        return unavailable("evidence", self.capabilities()["pipeline_health"])

    # ------------------------------------------------------------------ stored reports via API
    def _reports(self, method: str, origin: str, window, **filters) -> Result:
        if self.reports_api is None:
            return unavailable(origin, "Chưa kết nối API báo cáo.")
        return getattr(self.reports_api, method)(window, **filters)

    def pilots(self, window: TimeWindow | None = None, **filters) -> Result:
        return self._reports("pilots", "GET /pilots", window, **filters)

    def historical(self, window: TimeWindow | None = None, **filters) -> Result:
        return self._reports("historical", "GET /historical", window, **filters)

    def scenarios(self, window: TimeWindow | None = None, **filters) -> Result:
        return self._reports("scenarios", "GET /historical/scenarios", window, **filters)
