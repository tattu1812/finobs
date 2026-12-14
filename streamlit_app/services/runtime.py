"""Streamlit wiring: cached HTTP fetches and one provider per data mode.

* ``st.cache_data`` keys include the provider key (mode + URL), the path and the normalized query, so
  modes and filters never share entries. TTL defaults to the live API's own 15 s cache.
* Within one rerun, identical calls hit the cache: pages can ask for ``/health`` freely.
* Clients are ``st.cache_resource`` singletons (connection pooling, one in-process snapshot app).
"""
from __future__ import annotations

import streamlit as st

from streamlit_app.config import Settings
from streamlit_app.services.api_client import ApiResponse, FinObsApiClient, PagedResponse
from streamlit_app.services.api_provider import ITEM_MODELS, ApiProvider
from streamlit_app.services.historical_provider import HistoricalProvider
from streamlit_app.services.snapshot_provider import SnapshotProvider, make_snapshot_client

SETTINGS = Settings.from_env()
TTL = SETTINGS.cache_ttl_s


@st.cache_data(ttl=TTL, show_spinner=False, max_entries=512)
def _cached_get(provider_key: str, path: str, params: tuple, _client: FinObsApiClient) -> ApiResponse:
    return _client.get(path, params)


@st.cache_data(ttl=TTL, show_spinner=False, max_entries=256)
def _cached_get_all(provider_key: str, path: str, params: tuple, model_name: str, max_items: int,
                    _client: FinObsApiClient) -> PagedResponse:
    return _client.get_all_pages(path, dict(params), ITEM_MODELS[model_name], max_items=max_items)


class CachedFetcher:
    def __init__(self, client: FinObsApiClient, provider_key: str):
        self.client = client
        self.provider_key = provider_key

    def get(self, path, params):
        return _cached_get(self.provider_key, path, params, self.client)

    def get_all(self, path, params, model_name, max_items):
        return _cached_get_all(self.provider_key, path, params, model_name, max_items, self.client)


def clear_cache() -> None:
    """Manual refresh: drop cached API answers (clients and evidence stay)."""
    _cached_get.clear()
    _cached_get_all.clear()


@st.cache_resource(show_spinner=False)
def _live_client(url: str, timeout_s: float, retries: int) -> FinObsApiClient:
    return FinObsApiClient(url, timeout_s=timeout_s, retries=retries)


@st.cache_resource(show_spinner="Starting the in-process snapshot API…")
def _snapshot_client(timeout_s: float) -> FinObsApiClient:
    return make_snapshot_client(timeout_s)


def live_provider(settings: Settings = SETTINGS, url: str | None = None) -> ApiProvider:
    url = (url or settings.live_url).rstrip("/")
    client = _live_client(url, settings.timeout_s, settings.retries)
    key = f"live:{url}"
    return ApiProvider(key, "Live API (finobs-it)", f"Read-only FinObs API at {url}.", CachedFetcher(client, key),
                       base_url=url, stale_after_s=settings.stale_after_s, max_rows=settings.max_rows)


def snapshot_provider(settings: Settings = SETTINGS) -> SnapshotProvider:
    client = _snapshot_client(settings.timeout_s)
    return SnapshotProvider(CachedFetcher(client, "snapshot:in-process"), client=client,
                            stale_after_s=settings.stale_after_s, max_rows=settings.max_rows)


def historical_provider(settings: Settings = SETTINGS, url: str | None = None) -> HistoricalProvider:
    return HistoricalProvider(live_provider(settings, url), settings.evidence_dir)


def get_provider(mode: str, settings: Settings = SETTINGS, url: str | None = None):
    if mode == "live":
        return live_provider(settings, url)
    if mode == "historical":
        return historical_provider(settings, url)
    return snapshot_provider(settings)
