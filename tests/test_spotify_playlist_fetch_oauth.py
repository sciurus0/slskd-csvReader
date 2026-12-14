"""Tests for Spotify OAuth helpers (Bugbot PR #4 findings)."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import spotify_playlist_fetch as spf


class TestOAuthRedirectHost(unittest.TestCase):
    def test_loopback_host_accepted(self) -> None:
        host, port = spf._redirect_host_port("http://127.0.0.1:8765/callback")
        self.assertEqual(host, "127.0.0.1")
        self.assertEqual(port, 8765)

    def test_localhost_accepted(self) -> None:
        host, port = spf._redirect_host_port("http://localhost:8765/callback")
        self.assertEqual(host, "localhost")
        self.assertEqual(port, 8765)

    def test_non_loopback_rejected(self) -> None:
        with self.assertRaises(SystemExit):
            spf._redirect_host_port("http://0.0.0.0:8765/callback")

    def test_https_rejected(self) -> None:
        with self.assertRaises(SystemExit):
            spf._redirect_host_port("https://127.0.0.1:8765/callback")


class TestRedactSensitiveText(unittest.TestCase):
    def test_redacts_token_fields_in_json(self) -> None:
        body = json.dumps(
            {"error": "bad", "access_token": "secret", "refresh_token": "rt"}
        )
        out = spf._redact_sensitive_text(body, max_len=500)
        self.assertIn("***", out)
        self.assertNotIn("secret", out)


class TestOAuthCallbackPath(unittest.TestCase):
    def test_callback_path_from_redirect_uri(self) -> None:
        self.assertEqual(
            spf._oauth_callback_path("http://127.0.0.1:8765/callback"),
            "/callback",
        )

    def test_root_redirect_uses_slash(self) -> None:
        self.assertEqual(spf._oauth_callback_path("http://127.0.0.1:8765/"), "/")


class TestOAuthCallbackResult(unittest.TestCase):
    def test_stray_path_is_ignored(self) -> None:
        self.assertIsNone(
            spf._oauth_callback_result(
                "/favicon.ico",
                "/callback",
                "state",
            )
        )

    def test_valid_callback_returns_code(self) -> None:
        parsed = spf._oauth_callback_result(
            "/callback?code=abc&state=state",
            "/callback",
            "state",
        )
        self.assertIsNotNone(parsed)
        updates, _body = parsed
        self.assertEqual(updates, {"code": "abc"})


class TestEnsureUserAccessTokenExpiry(unittest.TestCase):
    def test_expires_at_set_after_interactive_login(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            token_path = Path(tmp) / "tokens.json"

            with (
                mock.patch.object(spf, "time") as time_mod,
                mock.patch.object(
                    spf, "interactive_authorize", return_value="auth-code"
                ),
                mock.patch.object(
                    spf,
                    "_exchange_code_for_tokens",
                    return_value={
                        "access_token": "at",
                        "refresh_token": "rt",
                        "expires_in": 3600,
                    },
                ),
            ):
                time_mod.time.return_value = 1180.0
                token = spf.ensure_user_access_token(
                    "client",
                    None,
                    "http://127.0.0.1:8765/callback",
                    token_path,
                    no_browser=True,
                )

            self.assertEqual(token, "at")
            saved = json.loads(token_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["expires_at"], 1180.0 + 3600)


class TestSaveJsonCache(unittest.TestCase):
    def test_token_and_throttle_use_shared_writer(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cache.json"
            spf._save_token_cache(path, {"a": 1})
            spf._save_throttle_cache(path, {"b": 2})
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"b": 2})


def _json_response(payload: dict, status: int = 200) -> mock.Mock:
    response = mock.Mock()
    response.status_code = status
    response.text = json.dumps(payload)
    response.json.return_value = payload
    response.headers = {}
    return response


class TestNoninteractiveRefresh(unittest.TestCase):
    def setUp(self) -> None:
        spf._reset_token_refresh_state()

    def tearDown(self) -> None:
        spf._reset_token_refresh_state()

    def test_fresh_cache_does_not_call_spotify(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tokens.json"
            path.write_text(
                json.dumps(
                    {
                        "access_token": "still-good",
                        "refresh_token": "refresh-me",
                        "expires_at": 10_000_000_000.0,
                    }
                ),
                encoding="utf-8",
            )
            with mock.patch.object(spf.requests, "post") as post:
                token, detail = spf.try_access_token_noninteractive(
                    "client", "secret", path
                )
            self.assertEqual(token, "still-good")
            self.assertEqual(detail, "ok (cached access token)")
            post.assert_not_called()

    def test_millisecond_expiry_is_not_treated_as_far_future(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tokens.json"
            # 1_700_000_000_000 ms == year 2023, so the access token is dead.
            path.write_text(
                json.dumps(
                    {
                        "access_token": "old",
                        "refresh_token": "refresh-me",
                        "expires_at": 1_700_000_000_000,
                    }
                ),
                encoding="utf-8",
            )
            payload = {
                "access_token": "new-access",
                "refresh_token": "new-refresh",
                "expires_in": 3600,
                "token_type": "Bearer",
            }
            with mock.patch.object(
                spf.requests, "post", return_value=_json_response(payload)
            ) as post:
                token, detail = spf.try_access_token_noninteractive(
                    "client", "secret", path
                )
            self.assertEqual(token, "new-access")
            self.assertEqual(detail, "ok (refreshed)")
            headers = post.call_args.kwargs["headers"]
            self.assertTrue(headers["Authorization"].startswith("Basic "))
            self.assertNotIn("client_secret", post.call_args.kwargs["data"])
            saved = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(saved["refresh_token"], "new-refresh")
            self.assertEqual(saved["token_auth"], "basic")

    def test_invalid_client_falls_back_to_form_secret(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tokens.json"
            path.write_text(
                json.dumps(
                    {
                        "access_token": "old",
                        "refresh_token": "refresh-me",
                        "expires_at": 1,
                    }
                ),
                encoding="utf-8",
            )
            ok = {
                "access_token": "new-access",
                "expires_in": 3600,
                "token_type": "Bearer",
            }
            with mock.patch.object(
                spf.requests,
                "post",
                side_effect=[
                    _json_response({"error": "invalid_client"}, status=400),
                    _json_response(ok),
                ],
            ) as post:
                token, detail = spf.try_access_token_noninteractive(
                    "client", "secret", path
                )
            self.assertEqual(token, "new-access")
            self.assertEqual(detail, "ok (refreshed)")
            self.assertEqual(post.call_count, 2)
            self.assertEqual(
                post.call_args_list[1].kwargs["data"]["client_secret"], "secret"
            )
            saved = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(saved["refresh_token"], "refresh-me")
            self.assertEqual(saved["token_auth"], "body")

    def test_invalid_grant_keeps_cache_and_does_not_retry_immediately(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tokens.json"
            original = {
                "access_token": "old",
                "refresh_token": "refresh-me",
                "expires_at": 1,
            }
            path.write_text(json.dumps(original), encoding="utf-8")
            with mock.patch.object(
                spf.requests,
                "post",
                return_value=_json_response({"error": "invalid_grant"}, status=400),
            ) as post:
                token, detail = spf.try_access_token_noninteractive(
                    "client", "secret", path
                )
                again, again_detail = spf.try_access_token_noninteractive(
                    "client", "secret", path, force_refresh=True
                )
            self.assertIsNone(token)
            self.assertIsNone(again)
            self.assertIn("6 months", detail)
            self.assertEqual(again_detail, detail)
            self.assertIn("Mac re-auth required", detail)
            self.assertEqual(post.call_count, 1)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), original)

    def test_pkce_without_secret_sends_client_id(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tokens.json"
            path.write_text(
                json.dumps(
                    {
                        "access_token": "old",
                        "refresh_token": "refresh-me",
                        "expires_at": 1,
                    }
                ),
                encoding="utf-8",
            )
            payload = {"access_token": "new-access", "expires_in": 3600}
            with mock.patch.object(
                spf.requests, "post", return_value=_json_response(payload)
            ) as post:
                token, _detail = spf.try_access_token_noninteractive(
                    "client", None, path
                )
            self.assertEqual(token, "new-access")
            self.assertNotIn("Authorization", post.call_args.kwargs["headers"])
            self.assertEqual(post.call_args.kwargs["data"]["client_id"], "client")
            self.assertNotIn("client_secret", post.call_args.kwargs["data"])

    def test_api_401_refreshes_once_and_retries(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tokens.json"
            path.write_text(
                json.dumps(
                    {
                        "access_token": "expired-access",
                        "refresh_token": "refresh-me",
                        "expires_at": 10_000_000_000.0,
                    }
                ),
                encoding="utf-8",
            )
            spf.try_access_token_noninteractive("client", "secret", path)
            payload = {"access_token": "new-access", "expires_in": 3600}
            session = mock.Mock()
            session.headers = {"Authorization": "Bearer expired-access"}
            expired = _json_response(
                {"error": {"status": 401, "message": "The access token expired"}},
                status=401,
            )
            ok = _json_response({"items": []})
            session.get.side_effect = [expired, ok]
            with mock.patch.object(
                spf.requests, "post", return_value=_json_response(payload)
            ) as post:
                body = spf._spotify_get_json(
                    session,
                    url="https://api.spotify.com/v1/me/playlists",
                    params={"limit": 1},
                    start_ts=spf.time.time(),
                    context="Playlist listing",
                    request_idx=1,
                )
            self.assertEqual(body, {"items": []})
            self.assertEqual(post.call_count, 1)
            self.assertEqual(session.get.call_count, 2)
            self.assertEqual(session.headers["Authorization"], "Bearer new-access")

    def test_second_401_does_not_loop(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tokens.json"
            path.write_text(
                json.dumps(
                    {
                        "access_token": "expired-access",
                        "refresh_token": "refresh-me",
                        "expires_at": 10_000_000_000.0,
                    }
                ),
                encoding="utf-8",
            )
            spf.try_access_token_noninteractive("client", "secret", path)
            session = mock.Mock()
            session.headers = {"Authorization": "Bearer expired-access"}
            expired = _json_response(
                {"error": {"status": 401, "message": "The access token expired"}},
                status=401,
            )
            session.get.side_effect = [expired, expired]
            with mock.patch.object(
                spf.requests,
                "post",
                return_value=_json_response(
                    {"access_token": "still-rejected", "expires_in": 3600}
                ),
            ) as post:
                with self.assertRaises(SystemExit) as raised:
                    spf._spotify_get_json(
                        session,
                        url="https://api.spotify.com/v1/me/playlists",
                        params=None,
                        start_ts=spf.time.time(),
                        context="Playlist listing",
                        request_idx=1,
                    )
            self.assertIn("access token", str(getattr(raised.exception, "msg", "")))
            self.assertEqual(session.get.call_count, 2)
            self.assertEqual(post.call_count, 1)

    def test_skip_block_calls_spotify_again(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tokens.json"
            path.write_text(
                json.dumps(
                    {
                        "access_token": "old",
                        "refresh_token": "refresh-me",
                        "expires_at": 1,
                    }
                ),
                encoding="utf-8",
            )
            denied = _json_response({"error": "invalid_grant"}, status=400)
            with mock.patch.object(spf.requests, "post", return_value=denied) as post:
                spf.try_access_token_noninteractive("client", "secret", path)
                spf.try_access_token_noninteractive(
                    "client", "secret", path, force_refresh=True
                )
                spf.try_access_token_noninteractive(
                    "client",
                    "secret",
                    path,
                    force_refresh=True,
                    skip_block=True,
                )
            self.assertEqual(post.call_count, 2)


class TestTokenStatusAction(unittest.TestCase):
    def test_maps_desk_action(self) -> None:
        from webapp import spotify_ops

        self.assertEqual(
            spotify_ops.token_action("ok (cached access token)", ok=True), "ok"
        )
        self.assertEqual(
            spotify_ops.token_action(
                "Spotify refresh token expired or was revoked (about 6 months). "
                "Mac re-auth required",
                ok=False,
            ),
            "reauth",
        )
        self.assertEqual(
            spotify_ops.token_action(
                "Spotify rejected the app credentials (invalid_client). "
                "stored tokens were kept",
                ok=False,
            ),
            "config",
        )
        self.assertEqual(
            spotify_ops.token_action(
                "Spotify token refresh unavailable (network error). "
                "Try again shortly; stored tokens were kept",
                ok=False,
            ),
            "retry",
        )
        self.assertEqual(
            spotify_ops.token_action(
                "SPOTIFY_CLIENT_ID not configured (env or config.ini / api.txt)",
                ok=False,
            ),
            "config",
        )


class TestDeskRefreshButton(unittest.TestCase):
    def test_browser_login_flag(self) -> None:
        from webapp import spotify_ops

        with mock.patch.dict(os.environ, {"SPOTIFY_BROWSER_LOGIN": "0"}):
            self.assertFalse(spotify_ops.browser_login_available())
        with mock.patch.dict(os.environ, {"SPOTIFY_BROWSER_LOGIN": "1"}):
            self.assertTrue(spotify_ops.browser_login_available())

    def test_browser_login_follows_the_host(self) -> None:
        from webapp import spotify_ops

        quiet = {
            "SPOTIFY_BROWSER_LOGIN": "",
            "DISPLAY": "",
            "WAYLAND_DISPLAY": "",
        }
        with mock.patch.dict(os.environ, quiet, clear=False):
            with mock.patch.object(spotify_ops.Path, "is_file", return_value=False):
                with mock.patch.object(spotify_ops.sys, "platform", "win32"):
                    with mock.patch.object(spotify_ops.os, "name", "nt"):
                        self.assertTrue(spotify_ops.browser_login_available())
                with mock.patch.object(spotify_ops.sys, "platform", "darwin"):
                    with mock.patch.object(spotify_ops.os, "name", "posix"):
                        self.assertTrue(spotify_ops.browser_login_available())
                with mock.patch.object(spotify_ops.sys, "platform", "linux"):
                    with mock.patch.object(spotify_ops.os, "name", "posix"):
                        self.assertFalse(spotify_ops.browser_login_available())
                        with mock.patch.dict(os.environ, {"DISPLAY": ":0"}):
                            self.assertTrue(spotify_ops.browser_login_available())
            with mock.patch.object(spotify_ops.Path, "is_file", return_value=True):
                with mock.patch.object(spotify_ops.sys, "platform", "linux"):
                    with mock.patch.dict(os.environ, {"DISPLAY": ":0"}):
                        self.assertFalse(spotify_ops.browser_login_available())

    def test_reauth_returns_a_url_for_this_browser(self) -> None:
        from urllib.parse import parse_qs, urlparse

        from webapp import spotify_ops

        spotify_ops._pending_logins.clear()
        status = {
            "ok": False,
            "action": "reauth",
            "detail": "token cache missing",
            "browser_login": False,
        }
        with (
            mock.patch.object(spotify_ops, "token_status", return_value=dict(status)),
            mock.patch.object(
                spotify_ops,
                "spotify_credentials",
                return_value=("client", "secret", "http://192.168.0.196:8766/callback"),
            ),
        ):
            result = spotify_ops.refresh_spotify_token()
        self.assertTrue(result["login_on_client"])
        self.assertFalse(result["login_launched"])
        parsed = urlparse(result["authorize_url"])
        self.assertEqual(parsed.netloc, "accounts.spotify.com")
        query = parse_qs(parsed.query)
        self.assertEqual(query["redirect_uri"], ["http://127.0.0.1:8765/callback"])
        self.assertNotIn("client_secret", result["authorize_url"])
        self.assertEqual(query["client_id"], ["client"])

    def test_finish_unknown_state(self) -> None:
        from webapp import spotify_ops

        spotify_ops._pending_logins.clear()
        result = spotify_ops.finish_client_login("code", "missing")
        self.assertTrue(result["missing"])
        self.assertFalse(result["ok"])

    def test_finish_saves_tokens(self) -> None:
        from webapp import spotify_ops

        spotify_ops._pending_logins.clear()
        spotify_ops._pending_logins["state"] = (
            spotify_ops.time.time() + 60,
            "verifier",
            "http://127.0.0.1:8765/callback",
            "client",
            "secret",
        )
        payload = {
            "access_token": "at",
            "refresh_token": "rt",
            "expires_in": 3600,
            "token_type": "Bearer",
        }
        with (
            mock.patch.object(
                spotify_ops, "_exchange_code_for_tokens", return_value=payload
            ) as exchange,
            mock.patch.object(spotify_ops, "save_initial_token_payload") as save,
            mock.patch.object(
                spotify_ops,
                "token_status",
                return_value={"ok": True, "action": "ok", "detail": "ok"},
            ),
        ):
            result = spotify_ops.finish_client_login("code", "state")
        exchange.assert_called_once()
        save.assert_called_once()
        self.assertTrue(result["ok"])
        self.assertNotIn("state", spotify_ops._pending_logins)

    def test_ready_token_does_not_open_login(self) -> None:
        from webapp import spotify_ops

        ready = {
            "ok": True,
            "action": "ok",
            "detail": "ok (refreshed)",
            "browser_login": True,
        }
        with mock.patch.object(spotify_ops, "token_status", return_value=dict(ready)):
            result = spotify_ops.refresh_spotify_token()
        self.assertIsNone(result["authorize_url"])
        self.assertFalse(result["login_on_client"])


if __name__ == "__main__":
    unittest.main()
