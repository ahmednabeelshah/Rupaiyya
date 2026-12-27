"""Regression tests for the Supabase egress fixes (2026-12-27).

Fix 1: common prices are published by market_refresh from its in-memory
catalogue instead of re-reading the ~850 KB catalogue document every 5 min.
Fix 2: sbdocs requests gzip and decompresses; the market-read edge function
serves ETag/private-cache/gzip responses.
Fix 4: market/news refresh no longer have standalone crons duplicating the
scalp_5m reusable-workflow calls.
"""
import gzip
import io
import json
import os
import unittest
from unittest.mock import patch

import common_price_backend
import sbdocs

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read_repo(path):
    with open(os.path.join(ROOT, path)) as handle:
        return handle.read()


class GzipResponse:
    def __init__(self, payload):
        self._body = io.BytesIO(gzip.compress(json.dumps(payload).encode()))
        self.headers = {"Content-Encoding": "gzip"}

    def read(self):
        return self._body.read()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def catalogue_fixture(now_ms):
    rows = []
    for venue, price in (("OKX", 100.0), ("BYBIT", 100.5), ("BITGET", 99.5), ("GATE", 130.0)):
        rows.append({
            "exchange": venue, "canonical_asset": "BTC", "last_price": price,
            "price_multiplier": 1.0, "quote_received_at": now_ms,
            "exchange_timestamp": now_ms, "market_type": "FUTURES",
            "quote": "USDT", "active": True,
        })
    return {"fresh": True, "updated_at": now_ms, "markets": rows}


class SbdocsGzip(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict("os.environ", {"SUPABASE_SECRET_KEY": "sb_secret_fixture"})
        self.env.start()
        self.addCleanup(self.env.stop)

    def test_headers_request_gzip(self):
        self.assertEqual(sbdocs._headers()["Accept-Encoding"], "gzip")

    def test_gzipped_read_is_decompressed(self):
        payload = [{"payload": {"fresh": True, "markets": [1, 2, 3]}}]
        with patch.object(sbdocs, "urlopen", return_value=GzipResponse(payload)) as get:
            self.assertEqual(sbdocs.read("app_state", "catalogue"),
                             {"fresh": True, "markets": [1, 2, 3]})
        self.assertEqual(get.call_args.args[0].get_header("Accept-encoding"), "gzip")

    def test_plain_read_still_works(self):
        body = io.BytesIO(json.dumps([{"payload": {"ok": 1}}]).encode())
        with patch.object(sbdocs, "urlopen", return_value=body):
            self.assertEqual(sbdocs.read("app_state", "pulse"), {"ok": 1})


class PriceDocuments(unittest.TestCase):
    def test_documents_match_previous_step_output(self):
        now_ms = 1_800_000_000_000
        catalogue = catalogue_fixture(now_ms)
        price_doc, health_doc, prices = common_price_backend.price_documents(catalogue, now_ms)
        # Same prices the old read-back step computed, outlier venue excluded.
        self.assertEqual(prices, common_price_backend.common_prices(catalogue, now_ms))
        self.assertEqual(len(prices), 1)
        self.assertEqual(prices[0]["symbol"], "BTCUSDT")
        self.assertEqual(prices[0]["venues"], ["BITGET", "BYBIT", "OKX"])
        self.assertEqual(json.loads(price_doc["json"]),
                         {"mode": "REFERENCE_ONLY", "updated_at": now_ms, "prices": prices})
        self.assertEqual(price_doc["updated_at"], now_ms // 1000)
        self.assertEqual(health_doc["status"], "COMMON_PRICE_READY")
        self.assertEqual(health_doc["quote_count"], 1)
        self.assertEqual(health_doc["last_success_at"], now_ms // 1000)

    def test_unavailable_when_catalogue_stale(self):
        now_ms = 1_800_000_000_000
        catalogue = catalogue_fixture(now_ms)
        catalogue["fresh"] = False
        _, health_doc, prices = common_price_backend.price_documents(catalogue, now_ms)
        self.assertEqual(prices, [])
        self.assertEqual(health_doc["status"], "COMMON_PRICE_UNAVAILABLE")
        self.assertNotIn("last_success_at", health_doc)


class WorkflowWiring(unittest.TestCase):
    def test_market_refresh_publishes_common_prices_in_memory(self):
        source = read_repo("market_refresh.py")
        self.assertIn("price_documents(cat,", source)
        self.assertIn("put('scanner_common_prices',price_doc,False)", source)
        self.assertIn("put('scanner_health',health_doc,False)", source)

    def test_common_price_step_skips_when_prices_fresh(self):
        # The scalp_5m step still runs (GitHub App cannot edit workflows), but
        # it must not re-read the catalogue when market_refresh just published.
        source = read_repo("common_price_backend.py")
        self.assertIn("COMMON_PRICE_ALREADY_FRESH", source)
        self.assertLess(source.index("scanner_common_prices"),
                        source.index('sbdocs.read("app_state", "catalogue")'))

    def test_standalone_schedule_guard(self):
        cases = [
            # Standalone cron: skip.
            ({"GITHUB_EVENT_NAME": "schedule",
              "GITHUB_WORKFLOW": "Rupaiyya Market Refresh"}, True),
            # Reusable call from scalp_5m: caller name, must run.
            ({"GITHUB_EVENT_NAME": "schedule",
              "GITHUB_WORKFLOW": "Rupaiyya 5m Scalp Scanner"}, False),
            # Manual/push runs of the standalone workflow: must run.
            ({"GITHUB_EVENT_NAME": "workflow_dispatch",
              "GITHUB_WORKFLOW": "Rupaiyya Market Refresh"}, False),
            ({"GITHUB_EVENT_NAME": "push",
              "GITHUB_WORKFLOW": "Rupaiyya Market Refresh"}, False),
            ({}, False),
        ]
        for env, expected in cases:
            with patch.dict("os.environ", env, clear=True):
                self.assertEqual(
                    sbdocs.standalone_schedule_run("Rupaiyya Market Refresh"),
                    expected, env)
        self.assertIn("standalone_schedule_run('Rupaiyya Market Refresh')",
                      read_repo("market_refresh.py"))
        self.assertIn('standalone_schedule_run("Rupaiyya News Refresh")',
                      read_repo("news_refresh.py"))

    def test_edge_function_caching_and_gzip(self):
        source = read_repo("supabase/functions/rupaiyya-market-read/index.ts")
        self.assertIn('"ETag"', source)
        self.assertIn("If-None-Match", source)
        self.assertIn("private, max-age=60, must-revalidate", source)
        self.assertIn('CompressionStream("gzip")', source)
        # Successful document responses no longer use no-store.
        self.assertIn("documentReply(req,{data:doc", source)


if __name__ == "__main__":
    unittest.main()
