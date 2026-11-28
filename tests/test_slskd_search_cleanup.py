"""Search cooldown after Errored/Cancelled; keep SLSKD search history."""

from __future__ import annotations

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import requests

from slskd_config import initial_circuit_breaker_state as fresh_breaker
import slskd_search as search_mod
from slskd_search import (
    _is_http_conflict,
    _search_state_needs_cooldown,
    configure_search_context,
    poll_responses_async,
)


class TestHelpers(unittest.TestCase):
    def test_conflict_true(self) -> None:
        resp = MagicMock()
        resp.status_code = 409
        self.assertTrue(_is_http_conflict(requests.exceptions.HTTPError(response=resp)))

    def test_cooldown_states(self) -> None:
        self.assertTrue(_search_state_needs_cooldown("Completed, Errored"))
        self.assertTrue(_search_state_needs_cooldown("Completed, Cancelled"))
        self.assertTrue(_search_state_needs_cooldown("Completed, Failed"))
        self.assertFalse(_search_state_needs_cooldown("Completed, TimedOut"))
        self.assertFalse(_search_state_needs_cooldown("Completed, Succeeded"))


class TestSearchCooldown(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        configure_search_context(
            host="http://slskd.test",
            api_path="/api/v0",
            headers={"X-API-KEY": "x"},
            rate_limit_delay=0,
            max_retries=1,
            search_timeout=5,
            poll_interval=0,
            max_polls=1,
            circuit_breaker_threshold=5,
            circuit_breaker_timeout=300,
            excluded_extensions=[],
            allowed_formats=[".mp3"],
            search_error_cooldown_seconds=1.0,
        )
        search_mod._circuit_breaker_state = fresh_breaker()

    async def test_errored_search_waits_before_return(self) -> None:
        state_resp = MagicMock()
        state_resp.status_code = 200
        state_resp.raise_for_status = MagicMock()
        state_resp.json.return_value = {
            "state": "Completed, Errored",
            "isComplete": True,
            "responses": [],
            "responseCount": 0,
        }
        responses_resp = MagicMock()
        responses_resp.status_code = 200
        responses_resp.raise_for_status = MagicMock()
        responses_resp.json.return_value = []

        with patch("slskd_search.requests.get", side_effect=[state_resp, responses_resp]), patch(
            "slskd_search.asyncio.sleep", new_callable=AsyncMock
        ) as sleep:
            out = await poll_responses_async("job-1")
        self.assertEqual(out, [])
        sleep.assert_awaited()
        # final cooldown call uses 1.0
        self.assertTrue(any(c.args and c.args[0] == 1.0 for c in sleep.await_args_list))

    async def test_timed_out_search_skips_cooldown(self) -> None:
        state_resp = MagicMock()
        state_resp.status_code = 200
        state_resp.raise_for_status = MagicMock()
        state_resp.json.return_value = {
            "state": "Completed, TimedOut",
            "isComplete": True,
            "responses": [],
            "responseCount": 0,
        }
        responses_resp = MagicMock()
        responses_resp.status_code = 200
        responses_resp.raise_for_status = MagicMock()
        responses_resp.json.return_value = []

        with patch("slskd_search.requests.get", side_effect=[state_resp, responses_resp]), patch(
            "slskd_search.asyncio.sleep", new_callable=AsyncMock
        ) as sleep:
            out = await poll_responses_async("job-2")
        self.assertEqual(out, [])
        sleep.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
