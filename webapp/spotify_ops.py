"""In-process Spotify helpers for the web UI.

Silent refresh always. Interactive login only when this process can open a browser.
"""

from __future__ import annotations

import os
import sys
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from slskd_config import load_api_txt
from spotify_playlist_fetch import (
    DEFAULT_REDIRECT_URI,
    ensure_user_access_token,
    fetch_user_playlists,
    try_access_token_noninteractive,
)
from webapp import runner

REAUTH_COMMAND = "NAS_HOST=nas bash scripts/nas-spotify-reauth.sh"
_login_lock = threading.Lock()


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


def refresh_spotify_token() -> Dict[str, Any]:
    """Force a refresh. On a computer with a browser, start Spotify login if it fails."""
    status = token_status(force_refresh=True, skip_block=True)
    status["login_launched"] = False
    if status["ok"] or not status.get("browser_login") or status.get("action") != "reauth":
        return status
    if not _login_lock.acquire(blocking=False):
        status["detail"] = "Spotify login is already open on this computer."
        return status
    try:
        status["login_launched"] = True
        client_id, client_secret, redirect = spotify_credentials()
        try:
            ensure_user_access_token(
                client_id,
                client_secret,
                redirect,
                token_cache_path(),
                False,
                require_browser=True,
            )
        except SystemExit as exc:
            detail = getattr(exc, "msg", None) or "Spotify login did not finish"
            failed = token_status()
            failed["ok"] = False
            failed["login_launched"] = True
            failed["detail"] = str(detail)
            failed["action"] = token_action(str(detail), ok=False)
            return failed
        done = token_status()
        done["login_launched"] = True
        return done
    finally:
        _login_lock.release()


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
