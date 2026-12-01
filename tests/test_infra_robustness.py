"""Độ bền hạ tầng (PL, Sprint 6): chặn lại các nguyên nhân làm đợt thu 25–28/11 bị mất dữ liệu.

1. Không bind mount FILE đơn lẻ từ host. Ngày 26/11 Docker Desktop khởi động trước distro WSL:
   mọi container mount file đơn lẻ (Spark, Trino, Prometheus, Marquez) lỗi "not a directory"
   và không tự lên lại; container chỉ dùng volume hoặc mount thư mục thì vẫn chạy.
2. Mọi service chạy lâu dài có restart: unless-stopped (Alertmanager từng thiếu).
3. Rule cảnh báo đủ trường, và không dùng metric không ai thu (node_exporter).
4. Alert Watchdog được đẩy ra heartbeat ngoài khi có HEARTBEAT_URL (dead man's switch).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
INFRA = ROOT / "infra"
COMPOSE = INFRA / "docker-compose.yml"
RULES = INFRA / "configs" / "prometheus" / "rules"
ENTRYPOINT = INFRA / "configs" / "alertmanager" / "entrypoint.sh"


def _services() -> dict:
    return yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))["services"]


def _bind_sources(service: dict) -> list[str]:
    out = []
    for vol in service.get("volumes", []) or []:
        source = vol.get("source", "") if isinstance(vol, dict) else str(vol).split(":", 1)[0]
        if source.startswith((".", "/")):
            out.append(source)
    return out


class ComposeRobustnessTest(unittest.TestCase):
    def test_no_single_file_bind_mounts(self):
        offenders = []
        for name, svc in _services().items():
            for source in _bind_sources(svc):
                if (INFRA / source).resolve().is_file():
                    offenders.append(f"{name}: {source}")
        self.assertEqual(offenders, [], "Bind mount file đơn lẻ: đưa file vào image (COPY) hoặc mount thư mục")

    def test_long_running_services_restart_unless_stopped(self):
        missing = [
            name for name, svc in _services().items()
            if svc.get("restart") != "no" and svc.get("restart") != "unless-stopped"
        ]
        self.assertEqual(missing, [], "Service chạy lâu dài phải có restart: unless-stopped")

    def test_config_baked_into_images(self):
        expected = {
            "spark/Dockerfile": "infra/configs/spark/metrics.properties",
            "trino/Dockerfile": "infra/configs/trino/catalog/iceberg.properties",
            "prometheus/Dockerfile": "infra/configs/prometheus/rules/",
            "alertmanager/Dockerfile": "infra/configs/alertmanager/entrypoint.sh",
            "marquez/Dockerfile": "infra/configs/marquez/marquez.yml",
        }
        for dockerfile, copied in expected.items():
            text = (INFRA / dockerfile).read_text(encoding="utf-8")
            self.assertIn(f"COPY {copied}", text, dockerfile)
            self.assertTrue((ROOT / copied.rstrip("/")).exists(), copied)


class TestsRunInCITest(unittest.TestCase):
    """Mọi file tests/test_*.py phải nằm trong một target Makefile mà CI gọi (sau Sprint 6–7 có
    7 file test bị bỏ sót: viết rồi nhưng CI không bao giờ chạy)."""

    def test_every_test_module_is_run_by_ci(self):
        import re

        makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
        ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
        ci_targets = set(re.findall(r"make ([a-z0-9-]+)", ci))
        # nội dung từng target: từ "name:" tới dòng trống
        targets = {m.group(1): m.group(2) for m in re.finditer(r"^([a-z0-9-]+):[^\n]*\n((?:\t[^\n]*\n?)*)", makefile, re.M)}
        covered = set()
        for name in ci_targets:
            covered |= set(re.findall(r"tests\.(test_[a-z0-9_]+)", targets.get(name, "")))
            covered |= set(re.findall(r"-p (test_[a-z0-9_]+)\.py", targets.get(name, "")))
        missing = sorted(p.stem for p in (ROOT / "tests").glob("test_*.py") if p.stem not in covered)
        self.assertEqual(missing, [], "Thêm vào một target test-* và gọi target đó trong .github/workflows/ci.yml")


class AlertRulesTest(unittest.TestCase):
    def _rules(self):
        for path in sorted(RULES.glob("*.yml")):
            doc = yaml.safe_load(path.read_text(encoding="utf-8"))
            for group in doc["groups"]:
                for rule in group["rules"]:
                    if "alert" in rule:
                        yield path.name, rule

    def test_every_alert_has_expr_severity_summary(self):
        for fname, rule in self._rules():
            with self.subTest(file=fname, alert=rule["alert"]):
                self.assertTrue(rule.get("expr"))
                self.assertIn("severity", rule.get("labels", {}))
                self.assertIn("summary", rule.get("annotations", {}))

    def test_no_rule_depends_on_unscraped_node_exporter(self):
        prom = yaml.safe_load((INFRA / "configs" / "prometheus" / "prometheus.yml").read_text(encoding="utf-8"))
        jobs = {j["job_name"] for j in prom["scrape_configs"]}
        for fname, rule in self._rules():
            if "node_" in str(rule["expr"]):
                self.assertIn("node-exporter", jobs, f"{fname}:{rule['alert']} dùng node_* nhưng không scrape node_exporter")

    def test_disk_clock_and_watchdog_alerts_exist(self):
        names = {rule["alert"] for _, rule in self._rules()}
        for required in ("Watchdog", "ClockSkew", "RawVolumeAlmostFull", "RawVolumeFillingUp", "SourceStale"):
            self.assertIn(required, names)


@unittest.skipUnless(shutil.which("sh"), "cần sh để chạy entrypoint Alertmanager")
class AlertmanagerEntrypointTest(unittest.TestCase):
    def _render(self, **env) -> dict:
        with tempfile.TemporaryDirectory() as tmp:
            full_env = {k: v for k, v in os.environ.items() if not k.startswith(("TELEGRAM_", "HEARTBEAT_"))}
            full_env.update({
                "ALERTMANAGER_PRINT_CONFIG": "1",
                "ALERTMANAGER_CONF": (Path(tmp) / "am.yml").as_posix(),
                "ALERTMANAGER_SECRET_DIR": Path(tmp).as_posix(),
                **env,
            })
            out = subprocess.run(["sh", str(ENTRYPOINT)], env=full_env, capture_output=True,
                                 text=True, encoding="utf-8", check=True)
            leaked = [v for k, v in env.items() if k in ("TELEGRAM_BOT_TOKEN", "HEARTBEAT_URL") and v in out.stdout]
            self.assertEqual(leaked, [], "Token/URL bí mật không được nằm trong file config")
            return yaml.safe_load(out.stdout)

    @staticmethod
    def _watchdog_route(conf: dict) -> dict:
        return next(r for r in conf["route"]["routes"] if 'alertname="Watchdog"' in r["matchers"])

    def test_without_env_everything_goes_to_null(self):
        conf = self._render()
        self.assertEqual(conf["route"]["receiver"], "null")
        self.assertEqual(self._watchdog_route(conf)["receiver"], "null")

    def test_heartbeat_url_routes_watchdog_every_5_minutes(self):
        conf = self._render(HEARTBEAT_URL="https://hc-ping.example/secret-uuid")
        route = self._watchdog_route(conf)
        self.assertEqual(route["receiver"], "heartbeat")
        self.assertEqual(route["repeat_interval"], "5m")
        receiver = next(r for r in conf["receivers"] if r["name"] == "heartbeat")
        self.assertIn("url_file", receiver["webhook_configs"][0])

    def test_telegram_and_heartbeat_together(self):
        conf = self._render(TELEGRAM_BOT_TOKEN="123:abc", TELEGRAM_CHAT_ID="-100", HEARTBEAT_URL="https://x/y")
        self.assertEqual(conf["route"]["receiver"], "telegram-finobs")
        self.assertEqual(self._watchdog_route(conf)["receiver"], "heartbeat")
        self.assertEqual({r["name"] for r in conf["receivers"]}, {"null", "telegram-finobs", "heartbeat"})


class ProducerDiskMetricTest(unittest.TestCase):
    def test_update_disk_metrics_sets_gauges(self):
        sys.path.insert(0, str(ROOT / "platform" / "ingest"))
        try:
            from prometheus_client import CollectorRegistry
        except ImportError:
            self.skipTest("cần prometheus_client")
        try:
            import produce
        except ImportError as exc:  # websockets/confluent_kafka thiếu trên máy dev
            self.skipTest(f"không import được produce.py: {exc}")
        from sinks import Metrics

        metrics = Metrics(CollectorRegistry())
        with tempfile.TemporaryDirectory() as tmp:
            free, total = produce.update_disk_metrics(tmp, metrics)
        self.assertGreater(total, 0)
        self.assertEqual(metrics.raw_volume_free._value.get(), free)
        self.assertEqual(metrics.raw_volume_size._value.get(), total)
        self.assertIsNone(produce.update_disk_metrics("", metrics))


if __name__ == "__main__":
    unittest.main()
