-- Cảnh báo do detector-runner ghi (OB-2, Sprint 6); agent đọc qua tool list_alerts / read_incident.
-- alert_id = băm (detector, metric, source, symbol, ts): runner quét lại cửa sổ chồng lấn mỗi phút
-- nên cùng một cảnh báo được phát hiện nhiều lần; ON CONFLICT (alert_id) DO NOTHING giữ idempotent.
CREATE TABLE IF NOT EXISTS alerts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    alert_id TEXT NOT NULL,
    detector TEXT NOT NULL,
    metric TEXT NOT NULL,
    source TEXT NOT NULL,
    symbol TEXT NOT NULL,
    asset TEXT NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL,
    severity TEXT NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    observed DOUBLE PRECISION,
    baseline DOUBLE PRECISION,
    evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'open',
    incident_id TEXT,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT unique_alert_id UNIQUE (alert_id),
    CONSTRAINT valid_alert_severity CHECK (severity IN ('low', 'medium', 'high', 'critical')),
    CONSTRAINT valid_alert_status CHECK (status IN ('open', 'resolved')),
    CONSTRAINT alert_evidence_is_object CHECK (jsonb_typeof(evidence) = 'object')
);

CREATE INDEX IF NOT EXISTS alerts_detected_at_idx ON alerts (detected_at);
CREATE INDEX IF NOT EXISTS alerts_asset_detected_idx ON alerts (asset, detected_at);
