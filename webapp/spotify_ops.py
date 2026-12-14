"""In-process Spotify helpers for the web UI.

Silent refresh always. Sign-in opens in the browser on the computer that
clicked the button. Spotify's reply stays on that computer's 127.0.0.1.
"""

from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from slskd_config import load_api_txt
from spotify_playlist_fetch import (
    DEFAULT_REDIRECT_URI,
    client_authorize_url,
    fetch_user_playlists,
    save_initial_token_payload,
    try_access_token_noninteractive,
    _exchange_code_for_tokens,
)
from webapp import runner

REAUTH_COMMAND = "NAS_HOST=nas bash scripts/nas-spotify-reauth.sh"
_pending_lock = threading.Lock()
_PENDING_SECONDS = 600.0
# state -> (expires_at, verifier, redirect, client_id, client_secret)
_pending_logins: Dict[str, Tuple[float, str, str, str, Optional[str]]] = {}


def token_cache_path() -> Path:
    env = os.environ.get("SPOTIFY_TOKEN_CACHE", "").strip()
    if env:
        return Path(env).expanduser().resolve()
    return (runner.workspace_path() / "spotify_tokens.json").resolve()


def spotify_credentials() -> Tuple[str, Optional[str], str]:
    secrets = load_api_txt()
    client_id = (
        os.environ.get("SPOTIFY_CLIENT_ID", "").strip()
        or secrets.get("spotify_client_id", "").strip()
    )
    client_secret = (
        os.environ.get("SPOTIFY_CLIENT_SECRET", "").strip()
        or secrets.get("spotify_client_secret", "").strip()
    ) or None
    redirect = (
        os.environ.get("SPOTIFY_REDIRECT_URI", "").strip()
        or secrets.get("spotify_redirect_uri", "").strip()
        or DEFAULT_REDIRECT_URI
    )
    return client_id, client_secret, redirect


def browser_login_available() -> bool:
    """True when this process can open Spotify login in a browser on its own computer.

    Spotify sends the login result to 127.0.0.1 on this same computer, so the
    browser has to be here. That is any Mac, Windows PC, or Linux desktop
    running Playlist Downloader. A container with no desktop (HarveyMCP) cannot.
    """
    flag = os.environ.get("SPOTIFY_BROWSER_LOGIN", "").strip().lower()
    if flag in ("0", "false", "no"):
        return False
    if flag in ("1", "true", "yes"):
        return True
    if Path("/.dockerenv").is_file():
        return False
    if os.name == "nt" or sys.platform in ("darwin", "win32", "cygwin"):
        return True
    return bool(os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY"))


def token_action(detail: str, *, ok: bool) -> str:
    """What the desk should offer: ok, config, retry, or reauth."""
    if ok:
        return "ok"
    lowered = (detail or "").lower()
    if "invalid_client" in lowered or "not configured" in lowered:
        return "config"
    if "try again shortly" in lowered or "unavailable" in lowered:
        return "retry"
    return "reauth"


def token_status(*, force_refresh: bool = False, skip_block: bool = False) -> Dict[str, Any]:
    path = token_cache_path()
    client_id, client_secret, _redirect = spotify_credentials()
    exists = path.is_file()
    browser_login = browser_login_available()
    if not client_id:
        detail = "SPOTIFY_CLIENT_ID not configured (env or config.ini / api.txt)"
        return {
            "ok": False,
            "path": str(path),
            "exists": exists,
            "detail": detail,
            "action": token_action(detail, ok=False),
            "browser_login": browser_login,
            "reauth_command": REAUTH_COMMAND,
        }
    token, detail = try_access_token_noninteractive(
        client_id,
        client_secret,
        path,
        force_refresh=force_refresh,
        skip_block=skip_block,
    )
    ok = bool(token)
    return {
        "ok": ok,
        "path": str(path),
        "exists": exists,
        "detail": detail,
        "action": token_action(detail, ok=ok),
        "browser_login": browser_login,
        "reauth_command": REAUTH_COMMAND,
    }


def _remember_login(state: str, verifier: str, redirect: str) -> None:
    client_id, client_secret, _redirect = spotify_credentials()
    now = time.time()
    with _pending_lock:
        expired = [key for key, item in _pending_logins.items() if item[0] < now]
        for key in expired:
            _pending_logins.pop(key, None)
        _pending_logins[state] = (
            now + _PENDING_SECONDS,
            verifier,
            redirect,
            client_id,
            client_secret,
        )


def refresh_spotify_token() -> Dict[str, Any]:
    """Force a refresh. If the saved login is dead, return a URL the client browser opens."""
    status = token_status(force_refresh=True, skip_block=True)
    status["login_launched"] = False
    status["authorize_url"] = None
    status["login_on_client"] = False
    if status["ok"] or status.get("action") != "reauth":
        return status
    client_id, _client_secret, redirect = spotify_credentials()
    url, state, verifier, redirect_used = client_authorize_url(client_id, redirect)
    _remember_login(state, verifier, redirect_used)
    status["authorize_url"] = url
    status["login_on_client"] = True
    return status


def finish_client_login(code: str, state: str) -> Dict[str, Any]:
    """Exchange a code caught on the client computer and store the new tokens."""
    with _pending_lock:
        item = _pending_logins.pop(state, None)
    if not item or item[0] < time.time():
        return {
            "ok": False,
            "missing": True,
            "detail": "Spotify sign-in expired. Click Refresh token again.",
        }
    _expires, verifier, redirect, client_id, client_secret = item
    try:
        payload = _exchange_code_for_tokens(
            code, redirect, client_id, client_secret, verifier
        )
        save_initial_token_payload(token_cache_path(), payload)
    except SystemExit as exc:
        detail = getattr(exc, "msg", None) or "Spotify sign-in failed"
        return {"ok": False, "missing": False, "detail": str(detail)}
    done = token_status()
    done["login_on_client"] = True
    return done


def fetch_library(*, max_playlists: Optional[int] = None) -> List[Dict[str, Any]]:
    """Return Spotify library playlists or raise RuntimeError with operator hint."""
    path = token_cache_path()
    client_id, client_secret, _redirect = spotify_credentials()
    if not client_id:
        raise RuntimeError(
            "SPOTIFY_CLIENT_ID not configured (env or config.ini / api.txt)."
        )
    token, detail = try_access_token_noninteractive(client_id, client_secret, path)
    if not token:
        action = token_action(detail, ok=False)
        if action == "retry":
            hint = "Wait a moment and try Refresh from Spotify again."
        elif action == "config":
            hint = "Fix the Spotify app credentials, then refresh this page."
        else:
            hint = f"Re-auth on Mac: {REAUTH_COMMAND}"
        raise RuntimeError(f"{detail}. {hint}")
    try:
        playlists = fetch_user_playlists(
            token,
            max_playlists=max_playlists,
            resolve_track_counts=False,
        )
    except SystemExit as exc:
        message = getattr(exc, "msg", None) or "Spotify library request failed"
        raise RuntimeError(str(message)) from exc
    return [
        {
            "index": i,
            "id": pl.get("id") or "",
            "name": pl.get("name") or pl.get("id") or "?",
            "tracks_total": pl.get("tracks_total", -1),
            "owner": pl.get("owner") or "",
            "public": bool(pl.get("public")),
        }
        for i, pl in enumerate(playlists, start=1)
    ]
