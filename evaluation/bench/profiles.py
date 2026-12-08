"""Isolated benchmark inputs; the legacy profile remains the default."""
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

@dataclass(frozen=True)
class Profile:
    name: str
    sources: tuple[str, ...]
    scenarios: Path
    split: Path
    data: Path
    cache: Path
    reports: Path

PROFILES = {
    "legacy_three_sources": Profile("legacy_three_sources", ("binance", "coinbase", "kraken"),
        ROOT / "evaluation/scenarios/generated", ROOT / "evaluation/bench/benchmark_split_s6.yaml",
        ROOT / "data/real", ROOT / "data/bench_cache", ROOT / "reports/sprint6"),
    "bronze_two_sources": Profile("bronze_two_sources", ("binance", "coinbase"),
        ROOT / "evaluation/scenarios/bronze_two_sources", ROOT / "evaluation/bench/benchmark_split_bronze_two_sources.yaml",
        ROOT / "data/bronze_two_sources", ROOT / "data/bench_cache_bronze_two_sources",
        ROOT / "reports/bronze_two_sources"),
}

def get_profile(name: str) -> Profile:
    try:
        return PROFILES[name]
    except KeyError as exc:
        raise ValueError(f"unknown benchmark profile: {name}") from exc
