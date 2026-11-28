"""Search job cleanup: delete after use; purge on HTTP 409."""

from __future__ import annotations

import unittest
from unittest.mock import MagicMock, patch

import requests

from slskd_config import initial_circuit_breaker_state as fresh_breaker
import slskd_search as search_mod
from slskd_search import (
    _is_http_conflict,
    configure_search_context,
    delete_search_job,
    purge_completed_searches,
    search_slskd_async,
)


class TestHttpConflict(unittest.TestCase):
    def test_conflict_true(self) -> None:
        resp = MagicMock()
        resp.status_code = 409
        exc = requests.exceptions.HTTPError(response=resp)
        self.assertTrue(_is_http_conflict(exc))

    def test_other_false(self) -> None:
        resp = MagicMock()
        resp.status_code = 500
        exc = requests.exceptions.HTTPError(response=resp)
        self.assertFalse(_is_http_conflict(exc))
        self.assertFalse(_is_http_conflict(RuntimeError("nope")))


class TestSearchCleanup(unittest.IsolatedAsyncioTestCase):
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
        )
        search_mod._circuit_breaker_state = fresh_breaker()

    async def test_delete_search_job_issues_delete(self) -> None:
        mock_resp = MagicMock()
        mock_resp.status_code = 204
        with patch("slskd_search.requests.delete", return_value=mock_resp) as delete:
            await delete_search_job("abc")
        delete.assert_called_once()
        args, kwargs = delete.call_args
        self.assertEqual(args[0], "http://slskd.test/api/v0/searches/abc")

    async def test_purge_completed_deletes_finished_only(self) -> None:
        list_resp = MagicMock()
        list_resp.status_code = 200
        list_resp.json.return_value = [
            {"id": "done1", "state": "Completed, TimedOut", "isComplete": True},
            {"id": "live1", "state": "InProgress", "isComplete": False},
            {"id": "done2", "state": "Completed, Errored", "isComplete": True},
        ]
        list_resp.raise_for_status = MagicMock()
        del_resp = MagicMock()
        del_resp.status_code = 204
        with patch("slskd_search.requests.get", return_value=list_resp), patch(
            "slskd_search.requests.delete", return_value=del_resp
        ) as delete:
            n = await purge_completed_searches()
        self.assertEqual(n, 2)
        deleted_urls = [c.args[0] for c in delete.call_args_list]
        self.assertEqual(
            deleted_urls,
            [
                "http://slskd.test/api/v0/searches/done1",
                "http://slskd.test/api/v0/searches/done2",
            ],
        )

    async def test_search_deletes_job_after_success(self) -> None:
        post_resp = MagicMock()
        post_resp.status_code = 200
        post_resp.raise_for_status = MagicMock()
        post_resp.json.return_value = {"id": "job-1"}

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

        del_resp = MagicMock()
        del_resp.status_code = 204

        with patch("slskd_search.requests.post", return_value=post_resp), patch(
            "slskd_search.requests.get", side_effect=[state_resp, responses_resp]
        ), patch("slskd_search.requests.delete", return_value=del_resp) as delete:
            out = await search_slskd_async("Artist Track")
        self.assertEqual(out, [])
        delete.assert_called()
        self.assertTrue(
            any("job-1" in str(c.args[0]) for c in delete.call_args_list)
        )


if __name__ == "__main__":
    unittest.main()
