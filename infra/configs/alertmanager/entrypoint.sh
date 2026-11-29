#!/bin/sh
# Tạo /tmp/alertmanager.yml từ biến môi trường; không nhúng token/URL bí mật vào file config.
#
#   TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID  có cả hai -> alert gửi vào Telegram; thiếu -> receiver "null"
#   HEARTBEAT_URL                          có -> alert Watchdog (luôn bắn) ping URL này mỗi 5 phút.
#                                          Dịch vụ ngoài (vd. healthchecks.io, chu kỳ 5', grace 10')
#                                          báo khi mất ping: Prometheus/Alertmanager/máy đã chết.
#   ALERTMANAGER_PRINT_CONFIG=1            chỉ in cấu hình rồi thoát (dùng cho test).
set -e

CONF="${ALERTMANAGER_CONF:-/tmp/alertmanager.yml}"
SECRET_DIR="${ALERTMANAGER_SECRET_DIR:-/tmp}"
TOKEN_FILE="$SECRET_DIR/telegram_bot_token"
HEARTBEAT_FILE="$SECRET_DIR/heartbeat_url"

if [ -n "${TELEGRAM_BOT_TOKEN:-}" ] && [ -n "${TELEGRAM_CHAT_ID:-}" ]; then
  DEFAULT_RECEIVER="telegram-finobs"
else
  DEFAULT_RECEIVER="null"
fi
if [ -n "${HEARTBEAT_URL:-}" ]; then
  WATCHDOG_RECEIVER="heartbeat"
else
  WATCHDOG_RECEIVER="null"
fi

{
  cat <<EOF
global:
  resolve_timeout: 5m

route:
  receiver: "$DEFAULT_RECEIVER"
  group_by: ['alertname', 'source', 'symbol', 'pillar']
  group_wait: 30s
  group_interval: 5m
  repeat_interval: 4h
  routes:
    - matchers:
        - alertname="Watchdog"
      receiver: "$WATCHDOG_RECEIVER"
      group_wait: 0s
      group_interval: 1m
      repeat_interval: 5m

receivers:
  - name: "null"
EOF
  if [ "$DEFAULT_RECEIVER" = "telegram-finobs" ]; then
    cat <<EOF
  - name: telegram-finobs
    telegram_configs:
      - bot_token_file: "$TOKEN_FILE"
        chat_id: ${TELEGRAM_CHAT_ID}
        parse_mode: HTML
        send_resolved: true
        message: |
          <b>[{{ .Status | toUpper }}] {{ .CommonLabels.alertname }}</b>
          Severity: {{ .CommonLabels.severity }} | Source: {{ .CommonLabels.source }} | Symbol: {{ .CommonLabels.symbol }}
          {{ range .Alerts }}{{ .Annotations.summary }}
          {{ end }}
EOF
  fi
  if [ "$WATCHDOG_RECEIVER" = "heartbeat" ]; then
    cat <<EOF
  - name: heartbeat
    webhook_configs:
      - url_file: "$HEARTBEAT_FILE"
        send_resolved: false
EOF
  fi
} > "$CONF"

if [ "${ALERTMANAGER_PRINT_CONFIG:-0}" = "1" ]; then
  cat "$CONF"
  exit 0
fi

if [ "$DEFAULT_RECEIVER" = "telegram-finobs" ]; then
  printf '%s' "$TELEGRAM_BOT_TOKEN" > "$TOKEN_FILE"
  chmod 600 "$TOKEN_FILE"
fi
if [ "$WATCHDOG_RECEIVER" = "heartbeat" ]; then
  printf '%s' "$HEARTBEAT_URL" > "$HEARTBEAT_FILE"
  chmod 600 "$HEARTBEAT_FILE"
fi

exec /bin/alertmanager --config.file="$CONF" --storage.path=/alertmanager
