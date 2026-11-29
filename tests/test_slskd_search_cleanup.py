"""Search cooldown after Errored/Cancelled; keep SLSKD search history."""

from __future__ import annotations

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import requests

from slskd_config import initial_circuit_breaker_state as fresh_breaker
import slskd_search as search_mod
from slskd_search import (
    _await_circuit_breaker_if_open,
    _is_http_conflict,
    _looks_like_soulseek_disconnect,
    _search_state_needs_cooldown,
    configure_search_context,
    poll_responses_async,
    search_slskd_async,
    soulseek_is_logged_in,
    wait_for_soulseek_login,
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


class TestSoulseekLoginGate(unittest.TestCase):
    def test_logged_in_requires_vpn_ready_when_present(self) -> None:
        self.assertTrue(
            soulseek_is_logged_in(
                {
                    "server": {"isLoggedIn": True, "isConnected": True},
                    "vpn": {"isReady": True},
                }
            )
        )
        self.assertFalse(
            soulseek_is_logged_in(
                {
                    "server": {"isLoggedIn": True, "isConnected": True},
                    "vpn": {"isReady": False},
                }
            )
        )

    def test_disconnect_text_detection(self) -> None:
        self.assertTrue(
            _looks_like_soulseek_disconnect(
                RuntimeError("must be connected and logged in (currently: Disconnected)")
            )
        )
        resp = MagicMock()
        resp.status_code = 409
        resp.text = "The server connection must be connected and logged in"
        self.assertTrue(
            _looks_like_soulseek_disconnect(requests.exceptions.HTTPError(response=resp))
        )


class TestSearchResilience(unittest.IsolatedAsyncioTestCase):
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
            circuit_breaker_threshold=2,
            circuit_breaker_timeout=30,
            excluded_extensions=[],
            allowed_formats=[".mp3"],
            search_error_cooldown_seconds=1.0,
            soulseek_login_poll_seconds=0.01,
            soulseek_login_wait_seconds=1.0,
        )
        search_mod._circuit_breaker_state = fresh_breaker()

    async def test_wait_for_login_polls_until_ready(self) -> None:
        down = {"server": {"isLoggedIn": False, "isConnected": False, "state": "Disconnected"}, "vpn": {"isReady": False}}
        up = {"server": {"isLoggedIn": True, "isConnected": True, "state": "Connected, LoggedIn"}, "vpn": {"isReady": True}}
        with patch("slskd_search._fetch_application_state_sync", side_effect=[down, up]), patch(
            "slskd_search.asyncio.sleep", new_callable=AsyncMock
        ) as sleep:
            ok = await wait_for_soulseek_login(reason="unit")
        self.assertTrue(ok)
        sleep.assert_awaited()

    async def test_breaker_blocks_instead_of_skipping(self) -> None:
        search_mod._circuit_breaker_state = {
            "consecutive_errors": 5,
            "circuit_open": True,
            "circuit_open_time": 0,  # long ago → remaining ≈ full timeout
        }
        # Force a small remaining wait by setting open_time to nearly now - timeout
        import time as time_mod

        search_mod._circuit_breaker_state["circuit_open_time"] = time_mod.time() - 29
        with patch("slskd_search.asyncio.sleep", new_callable=AsyncMock) as sleep:
            await _await_circuit_breaker_if_open()
        sleep.assert_awaited()
        self.assertFalse(search_mod._circuit_breaker_state["circuit_open"])
        self.assertEqual(search_mod._circuit_breaker_state["consecutive_errors"], 0)

    async def test_search_waits_for_login_then_posts(self) -> None:
        post_resp = MagicMock()
        post_resp.status_code = 200
        post_resp.raise_for_status = MagicMock()
        post_resp.json.return_value = {"id": "search-1"}

        state_resp = MagicMock()
        state_resp.status_code = 200
        state_resp.raise_for_status = MagicMock()
        state_resp.json.return_value = {
            "state": "Completed, Succeeded",
            "isComplete": True,
            "responses": [{"files": []}],
            "responseCount": 0,
        }
        responses_resp = MagicMock()
        responses_resp.status_code = 200
        responses_resp.raise_for_status = MagicMock()
        responses_resp.json.return_value = []

        with patch(
            "slskd_search.wait_for_soulseek_login",
            new_callable=AsyncMock,
            return_value=True,
        ), patch(
            "slskd_search.requests.post", return_value=post_resp
        ) as post, patch(
            "slskd_search.requests.get", side_effect=[state_resp, responses_resp]
        ), patch(
            "slskd_search.asyncio.sleep", new_callable=AsyncMock
        ):
            out = await search_slskd_async("Artist Track")
        self.assertEqual(out, [{"files": []}])
        post.assert_called_once()

    async def test_disconnect_does_not_trip_breaker(self) -> None:
        err = RuntimeError("The server connection must be connected and logged in (currently: Disconnected)")
        post_ok = MagicMock()
        post_ok.status_code = 200
        post_ok.raise_for_status = MagicMock()
        post_ok.json.return_value = {"id": "search-2"}

        state_resp = MagicMock()
        state_resp.status_code = 200
        state_resp.raise_for_status = MagicMock()
        state_resp.json.return_value = {
            "state": "Completed, Succeeded",
            "isComplete": True,
            "responses": [],
            "responseCount": 0,
        }
        responses_resp = MagicMock()
        responses_resp.status_code = 200
        responses_resp.raise_for_status = MagicMock()
        responses_resp.json.return_value = []

        # First POST raises disconnect; after login wait, second POST succeeds.
        with patch(
            "slskd_search.wait_for_soulseek_login",
            new_callable=AsyncMock,
            return_value=True,
        ), patch(
            "slskd_search.soulseek_is_logged_in", return_value=False
        ), patch(
            "slskd_search.requests.post", side_effect=[err, post_ok]
        ), patch(
            "slskd_search.requests.get", side_effect=[state_resp, responses_resp]
        ), patch(
            "slskd_search.asyncio.sleep", new_callable=AsyncMock
        ):
            out = await search_slskd_async("Artist Track")
        self.assertEqual(out, [])
        self.assertFalse(search_mod._circuit_breaker_state["circuit_open"])
        self.assertEqual(search_mod._circuit_breaker_state["consecutive_errors"], 0)


if __name__ == "__main__":
    unittest.main()
