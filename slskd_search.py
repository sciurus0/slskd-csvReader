"""
Search and ranking utilities for the slskd_spotify workflow.
"""

import asyncio
import concurrent.futures
import os
import re
import time
from asyncio import TimeoutError
from typing import Any, Dict, List, Optional, Tuple

import requests

from slskd_config import (
    ALLOWED_FORMATS,
    API_PATH,
    CIRCUIT_BREAKER_THRESHOLD,
    CIRCUIT_BREAKER_TIMEOUT,
    EXCLUDED_EXTENSIONS,
    HOST,
    MAX_POLLS,
    MAX_RETRIES,
    POLL_INTERVAL,
    RATE_LIMIT_DELAY,
    SEARCH_ERROR_COOLDOWN_SECONDS,
    SEARCH_TIMEOUT,
    SOULSEEK_LOGIN_POLL_SECONDS,
    SOULSEEK_LOGIN_WAIT_SECONDS,
    initial_circuit_breaker_state,
    make_headers,
    API_KEY,
)
from slskd_logging import logger
from slskd_normalize import normalized_contains, path_matches_row

_host = HOST
_api_path = API_PATH
_headers = make_headers(API_KEY)
_rate_limit_delay = RATE_LIMIT_DELAY
_max_retries = MAX_RETRIES
_search_timeout = SEARCH_TIMEOUT
_poll_interval = POLL_INTERVAL
_max_polls = MAX_POLLS
_circuit_breaker_threshold = CIRCUIT_BREAKER_THRESHOLD
_circuit_breaker_timeout = CIRCUIT_BREAKER_TIMEOUT
_search_error_cooldown_seconds = SEARCH_ERROR_COOLDOWN_SECONDS
_soulseek_login_poll_seconds = SOULSEEK_LOGIN_POLL_SECONDS
_soulseek_login_wait_seconds = SOULSEEK_LOGIN_WAIT_SECONDS
_excluded_extensions = list(EXCLUDED_EXTENSIONS)
_allowed_formats = list(ALLOWED_FORMATS)
_circuit_breaker_state = initial_circuit_breaker_state()


def configure_search_context(
    *,
    host: str,
    api_path: str,
    headers: Dict[str, str],
    rate_limit_delay: float,
    max_retries: int,
    search_timeout: int,
    poll_interval: int,
    max_polls: int,
    circuit_breaker_threshold: int,
    circuit_breaker_timeout: int,
    excluded_extensions: List[str],
    allowed_formats: List[str],
    search_error_cooldown_seconds: float = SEARCH_ERROR_COOLDOWN_SECONDS,
    soulseek_login_poll_seconds: float = SOULSEEK_LOGIN_POLL_SECONDS,
    soulseek_login_wait_seconds: float = SOULSEEK_LOGIN_WAIT_SECONDS,
) -> None:
    """Configure runtime values used by search/ranking logic."""
    global _host, _api_path, _headers, _rate_limit_delay, _max_retries, _search_timeout
    global _poll_interval, _max_polls, _circuit_breaker_threshold, _circuit_breaker_timeout
    global _search_error_cooldown_seconds, _excluded_extensions, _allowed_formats
    global _soulseek_login_poll_seconds, _soulseek_login_wait_seconds

    _host = host
    _api_path = api_path
    _headers = headers
    _rate_limit_delay = rate_limit_delay
    _max_retries = max_retries
    _search_timeout = search_timeout
    _poll_interval = poll_interval
    _max_polls = max_polls
    _circuit_breaker_threshold = circuit_breaker_threshold
    _circuit_breaker_timeout = circuit_breaker_timeout
    _search_error_cooldown_seconds = search_error_cooldown_seconds
    _soulseek_login_poll_seconds = soulseek_login_poll_seconds
    _soulseek_login_wait_seconds = soulseek_login_wait_seconds
    _excluded_extensions = excluded_extensions
    _allowed_formats = allowed_formats


def _responses_from_search_payload(data: object) -> List[Dict[str, Any]]:
    if isinstance(data, dict):
        raw = data.get("responses") or data.get("Responses") or []
        return raw if isinstance(raw, list) else []
    if isinstance(data, list):
        return data
    return []


def _search_job_complete(data: Dict[str, Any]) -> bool:
    if data.get("isComplete") is True:
        return True
    state = str(data.get("state") or "")
    return "completed" in state.lower()


def _is_http_conflict(exc: BaseException) -> bool:
    """True when SLSKD rejected a new search (HTTP 409 Conflict)."""
    if isinstance(exc, requests.exceptions.HTTPError) and exc.response is not None:
        return exc.response.status_code == 409
    return False


def _exception_text(exc: BaseException) -> str:
    parts = [str(exc)]
    if isinstance(exc, requests.exceptions.HTTPError) and exc.response is not None:
        try:
            parts.append(exc.response.text or "")
        except Exception:  # noqa: BLE001
            pass
    return " ".join(parts).lower()


def _looks_like_soulseek_disconnect(exc: BaseException) -> bool:
    """True when failure is VPN/Soulseek disconnect rather than a normal search miss."""
    text = _exception_text(exc)
    needles = (
        "disconnected",
        "not logged in",
        "must be connected",
        "vpn",
        "awaiting vpn",
        "not connected",
    )
    return any(n in text for n in needles)


def _search_state_needs_cooldown(state: Optional[str]) -> bool:
    """True for terminal states that leave SLSKD briefly unwilling to start another search."""
    s = (state or "").lower()
    return any(tok in s for tok in ("errored", "cancelled", "canceled", "failed"))


async def _cooldown_after_bad_search(state: Optional[str]) -> None:
    if not _search_state_needs_cooldown(state):
        return
    if _search_error_cooldown_seconds <= 0:
        return
    logger.info(
        "Search ended %r; waiting %.1fs before next search",
        state,
        _search_error_cooldown_seconds,
    )
    await asyncio.sleep(_search_error_cooldown_seconds)


def _fetch_application_state_sync() -> Dict[str, Any]:
    url = f"{_host.rstrip('/')}{_api_path}/application"
    resp = requests.get(url, headers=_headers, timeout=min(15, _search_timeout))
    resp.raise_for_status()
    data = resp.json()
    return data if isinstance(data, dict) else {}


def soulseek_is_logged_in(app_state: Optional[Dict[str, Any]] = None) -> bool:
    """True when SLSKD reports Soulseek connected+logged-in (and VPN ready when present)."""
    state = app_state if app_state is not None else _fetch_application_state_sync()
    server = state.get("server") if isinstance(state.get("server"), dict) else {}
    vpn = state.get("vpn") if isinstance(state.get("vpn"), dict) else {}
    logged_in = bool(server.get("isLoggedIn"))
    connected = bool(server.get("isConnected"))
    # vpn.isReady is preferred when the field exists; older payloads may omit vpn.
    if "isReady" in vpn:
        return logged_in and connected and bool(vpn.get("isReady"))
    return logged_in and connected


async def wait_for_soulseek_login(*, reason: str = "") -> bool:
    """Poll /application until Soulseek is logged in, or until wait budget expires."""
    deadline = time.time() + max(0.0, float(_soulseek_login_wait_seconds))
    poll = max(0.5, float(_soulseek_login_poll_seconds))
    logged_reason = f" ({reason})" if reason else ""
    while True:
        try:
            app_state = await _run_in_thread(_fetch_application_state_sync)
            if soulseek_is_logged_in(app_state):
                logger.info("SLSKD Soulseek login ready%s", logged_reason)
                return True
            server = app_state.get("server") if isinstance(app_state.get("server"), dict) else {}
            logger.warning(
                "Waiting for SLSKD Soulseek login%s — server.state=%r isLoggedIn=%r",
                logged_reason,
                server.get("state"),
                server.get("isLoggedIn"),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("Waiting for SLSKD Soulseek login%s — application probe failed: %s", logged_reason, exc)

        if time.time() >= deadline:
            logger.error(
                "Timed out after %.0fs waiting for SLSKD Soulseek login%s",
                _soulseek_login_wait_seconds,
                logged_reason,
            )
            return False
        remaining = deadline - time.time()
        await asyncio.sleep(min(poll, max(0.5, remaining)))


async def _await_circuit_breaker_if_open() -> None:
    """Block until breaker cooldown ends, then reset — never skip-fail the queue."""
    global _circuit_breaker_state
    if not _circuit_breaker_state["circuit_open"]:
        return
    elapsed = time.time() - float(_circuit_breaker_state["circuit_open_time"] or 0)
    remaining = float(_circuit_breaker_timeout) - elapsed
    if remaining > 0:
        logger.warning(
            "Circuit breaker open; waiting %.1fs before retrying search (not skipping queue)",
            remaining,
        )
        await asyncio.sleep(remaining)
    logger.info("Circuit breaker cooldown finished; resetting")
    _circuit_breaker_state["circuit_open"] = False
    _circuit_breaker_state["consecutive_errors"] = 0


async def _run_in_thread(func, *args, **kwargs):
    loop = asyncio.get_event_loop()
    with concurrent.futures.ThreadPoolExecutor() as pool:
        return await loop.run_in_executor(pool, lambda: func(*args, **kwargs))


async def _fetch_search_responses(job_id: str) -> List[Dict[str, Any]]:
    """Fetch results from the responses endpoint (canonical list when a search finishes)."""
    responses_url = f"{_host.rstrip('/')}{_api_path}/searches/{job_id}/responses"
    resp = await _run_in_thread(
        requests.get, responses_url, headers=_headers, timeout=_search_timeout
    )
    resp.raise_for_status()
    return _responses_from_search_payload(resp.json())


async def poll_responses_async(job_id):
    """Poll search job state until complete, then return responses from the responses endpoint."""
    state_url = f"{_host.rstrip('/')}{_api_path}/searches/{job_id}"
    latest_inline: List[Dict[str, Any]] = []
    last_state: Optional[str] = None

    for poll_num in range(_max_polls):
        if poll_num > 0:
            await asyncio.sleep(_poll_interval)

        try:
            resp = await _run_in_thread(
                requests.get, state_url, headers=_headers, timeout=_search_timeout
            )
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, dict):
                continue

            last_state = str(data.get("state") or "")
            inline = _responses_from_search_payload(data)
            if inline:
                latest_inline = inline

            if _search_job_complete(data):
                results = await _fetch_search_responses(job_id)
                if not results and latest_inline:
                    results = latest_inline
                response_count = data.get("responseCount") or data.get("ResponseCount")
                logger.info(
                    "Search complete: %d response(s) fetched, state=%r, responseCount=%r",
                    len(results),
                    last_state,
                    response_count,
                )
                await _cooldown_after_bad_search(last_state)
                return results
        except Exception as e:
            logger.warning(f"Error during polling: {e}")

    if latest_inline:
        logger.info(
            "Search poll limit reached (%d poll(s)); returning %d inline response(s)",
            _max_polls,
            len(latest_inline),
        )
        await _cooldown_after_bad_search(last_state)
        return latest_inline

    try:
        results = await _fetch_search_responses(job_id)
        if results:
            logger.info(
                "Search poll limit reached (%d poll(s)); fetched %d response(s) from responses endpoint",
                _max_polls,
                len(results),
            )
        await _cooldown_after_bad_search(last_state)
        return results
    except Exception as e:
        logger.warning(f"Error fetching responses after poll limit: {e}")
        await _cooldown_after_bad_search(last_state)
        return []


async def search_slskd_async(pattern):
    """Run a search with timeout and retry logic.

    Keeps SLSKD search history. After Errored/Cancelled/Failed searches (or HTTP 409),
    waits briefly before the next POST so SLSKD can accept another search.

    On VPN/Soulseek disconnect: wait until /application reports logged-in, then retry
    the same search (checkpoint continues the queue). Circuit breaker blocks and
    retries after cooldown — it never skip-fails the rest of the playlist.
    """
    post_url = f"{_host.rstrip('/')}{_api_path}/searches"
    logger.info(f"⬢ POST {post_url} payload: {{'SearchText': '{pattern}'}}")

    global _circuit_breaker_state
    await _await_circuit_breaker_if_open()

    if not await wait_for_soulseek_login(reason="before search"):
        logger.error("Cannot search %r — SLSKD Soulseek still not logged in", pattern)
        return []

    retries = 0
    while retries <= _max_retries:
        try:
            resp = await asyncio.wait_for(
                _run_in_thread(
                    requests.post,
                    post_url,
                    json={"SearchText": pattern},
                    headers=_headers,
                    timeout=_search_timeout,
                ),
                timeout=_search_timeout,
            )
            resp.raise_for_status()
            data = resp.json()
            job_id = data.get("id") or data.get("SearchId")
            if not job_id:
                raise RuntimeError(f"No job ID returned by POST: {data}")

            _circuit_breaker_state["consecutive_errors"] = 0
            await asyncio.sleep(_rate_limit_delay)
            responses = await asyncio.wait_for(
                poll_responses_async(job_id), timeout=_search_timeout
            )
            return responses

        except (TimeoutError, requests.exceptions.RequestException, RuntimeError) as e:
            logger.warning(
                f"Search operation error for '{pattern}': {e}. Retry {retries+1}/{_max_retries+1}"
            )

            # VPN / Soulseek down: wait for login and retry same search — do not burn breaker.
            logged_in = False
            try:
                logged_in = soulseek_is_logged_in()
            except Exception:  # noqa: BLE001
                logged_in = False
            if _looks_like_soulseek_disconnect(e) or (
                _is_http_conflict(e) and not logged_in
            ):
                logger.warning(
                    "Search failed while SLSKD Soulseek is down; waiting for reconnect before retry"
                )
                if await wait_for_soulseek_login(reason="after disconnect"):
                    _circuit_breaker_state["consecutive_errors"] = 0
                    continue
                logger.error("Gave up waiting for Soulseek login for %r", pattern)
                return []

            if _is_http_conflict(e):
                # Logged-in 409: real search concurrency conflict — stronger backoff.
                backoff = max(
                    _search_error_cooldown_seconds,
                    _rate_limit_delay * (2 ** max(1, retries)),
                )
                logger.info(
                    "Search POST conflict (409) while logged in; waiting %.1fs before retry",
                    backoff,
                )
                await asyncio.sleep(backoff)

            retries += 1
            _circuit_breaker_state["consecutive_errors"] += 1

            if (
                _circuit_breaker_state["consecutive_errors"]
                >= _circuit_breaker_threshold
            ):
                logger.error(
                    f"Circuit breaker threshold reached after {_circuit_breaker_threshold} consecutive errors"
                )
                _circuit_breaker_state["circuit_open"] = True
                _circuit_breaker_state["circuit_open_time"] = time.time()
                await _await_circuit_breaker_if_open()
                # After cooldown, retry this same search instead of abandoning the queue.
                retries = 0
                continue

            if retries > _max_retries:
                logger.error(f"Max retries reached for '{pattern}'")
                return []

            await asyncio.sleep(_rate_limit_delay * (2**retries))

    return []


def file_has_excluded_extension(filename, excluded_extensions):
    """Check if a file has one of the excluded extensions."""
    if not filename:
        return False
    return any(filename.lower().endswith(ext.lower()) for ext in excluded_extensions)


def get_priority_group(filename):
    """Return format-priority index for a filename, or 999 if disallowed."""
    if not filename:
        return 999

    if file_has_excluded_extension(filename, _excluded_extensions):
        return 999

    for i, ext in enumerate(_allowed_formats):
        if filename.lower().endswith(ext.lower()):
            return i
    return 999


def score_filename_cleanliness(filename, artist, album, track):
    """Score how well a filename matches expected music naming patterns."""
    if not filename:
        return 0.0
    score = 5.0
    basename = os.path.basename(filename)
    name_without_ext = os.path.splitext(basename)[0]
    name_lower = name_without_ext.lower()
    artist_lower = artist.lower()
    album_lower = album.lower()
    track_lower = track.lower()

    if album_lower and track_lower:
        perfect_pattern = f"{artist_lower} - {album_lower} - {track_lower}"
        if name_lower == perfect_pattern:
            return 10.0
    elif track_lower and not album_lower:
        perfect_pattern = f"{artist_lower} - {track_lower}"
        if name_lower == perfect_pattern:
            return 9.5
    elif album_lower and not track_lower:
        perfect_pattern = f"{artist_lower} - {album_lower}"
        if name_lower == perfect_pattern:
            return 9.0

    track_number_pattern = r"^\d{1,2}[-.\s]+"
    if re.search(track_number_pattern, name_lower):
        score += 0.5

    safe_artist = re.escape(artist_lower)
    safe_album = re.escape(album_lower) if album_lower else ""
    safe_track = re.escape(track_lower) if track_lower else ""

    if album_lower and track_lower:
        patterns = [
            rf"{safe_artist} - {safe_album} - \d+[-.\s]+{safe_track}",
            rf"{safe_artist} - {safe_album} - {safe_track}",
        ]
    elif track_lower and not album_lower:
        patterns = [
            rf"{safe_artist} - \d+[-.\s]+{safe_track}",
            rf"{safe_artist} - {safe_track}",
            rf"\d+[-.\s]+{safe_artist} - {safe_track}",
        ]
    elif album_lower and not track_lower:
        patterns = [rf"{safe_artist} - {safe_album}"]
    else:
        patterns = [rf"{safe_artist}"]

    for pattern in patterns:
        if re.search(pattern, name_lower):
            score += 1.5
            break

    if artist_lower in name_lower:
        score += 1.0
    else:
        score -= 2.0

    if track_lower and normalized_contains(filename, track):
        score += 1.0
    elif track_lower:
        score -= 3.0

    if album_lower and normalized_contains(filename, album):
        score += 0.5

    suspicious_terms = [
        "remix",
        "mix",
        "edit",
        "live",
        "cover",
        "instrumental",
        "acoustic",
        "demo",
        "alternate",
        "dj",
        "radio edit",
        "extended",
        "version",
    ]
    for term in suspicious_terms:
        if term in name_lower:
            score -= 1.5

    if len(name_without_ext) > 60:
        score -= 0.5
    return max(0.0, min(score, 10.0))


def rank_all_results(
    responses: List[Dict[str, Any]],
    artist: str,
    album: Optional[str] = None,
    track: Optional[str] = None,
    target_duration_ms: Optional[int] = None,
    search_strategy: Optional[str] = None,
):
    """Rank valid results and return (ranked_candidates, rejection_reasons)."""
    all_candidates = []
    rejection_reasons = []

    def _extract_duration_ms(file_info: Dict[str, Any]) -> Optional[int]:
        # slskd payloads are not fully stable across versions; try common keys.
        for key in ("duration_ms", "durationMs"):
            val = file_info.get(key)
            if val is not None:
                try:
                    return int(float(val))
                except (TypeError, ValueError):
                    pass
        # Some payloads may expose seconds-style durations.
        for key in ("duration", "length"):
            val = file_info.get(key)
            if val is not None:
                try:
                    num = float(val)
                    # Heuristic: small values likely seconds, large values likely ms.
                    return int(num * 1000) if num < 10000 else int(num)
                except (TypeError, ValueError):
                    pass
        return None

    for response in responses:
        username = response.get("username")
        for file_info in response.get("files", []):
            filename = file_info.get("filename", "")
            if file_has_excluded_extension(filename, _excluded_extensions):
                rejection_reasons.append(f"excluded extension: {os.path.splitext(filename)[1]}")
                continue

            priority = get_priority_group(filename)
            if priority >= len(_allowed_formats):
                rejection_reasons.append(f"not allowed format: {os.path.splitext(filename)[1]}")
                continue

            has_album_match = False
            if track and album:
                match_found, has_album_match = path_matches_row(
                    filename,
                    artist=artist,
                    album=album,
                    track=track,
                    search_strategy=search_strategy,
                )
            elif track and not album:
                match_found, _ = path_matches_row(
                    filename,
                    artist=artist,
                    track=track,
                    search_strategy=search_strategy,
                )
            elif album and not track:
                match_found, has_album_match = path_matches_row(
                    filename,
                    artist=artist,
                    album=album,
                    search_strategy=search_strategy,
                )
            else:
                match_found = normalized_contains(filename, artist)

            if not match_found:
                rejection_reasons.append("no match for search criteria")
                continue

            cleanliness_score = score_filename_cleanliness(
                filename, artist, album or "", track or ""
            )
            candidate = {
                "username": username,
                "filename": filename,
                "size": file_info.get("size", 0),
                "priority": priority,
                "cleanliness": cleanliness_score,
                "has_album_match": has_album_match,
                "file_id": file_info.get("id") or file_info.get("file_id"),
                "original_response": response,
                "file_info": file_info,
            }
            duration_ms = _extract_duration_ms(file_info)
            candidate["duration_ms"] = duration_ms
            if target_duration_ms is not None and duration_ms is not None:
                candidate["duration_delta_ms"] = abs(duration_ms - target_duration_ms)
            else:
                candidate["duration_delta_ms"] = None
            all_candidates.append(candidate)

    all_candidates.sort(
        key=lambda x: (
            x["priority"],
            -x["cleanliness"],
            -x["size"],
            x["duration_delta_ms"] if x["duration_delta_ms"] is not None else 10**12,
        )
    )

    if all_candidates:
        logger.info(f"Ranked {len(all_candidates)} valid candidates")
        top_n = min(5, len(all_candidates))
        logger.info(f"Top {top_n} candidates:")
        for i, candidate in enumerate(all_candidates[:top_n], 1):
            format_type = _allowed_formats[candidate["priority"]]
            album_indicator = " [ALBUM MATCH]" if candidate.get("has_album_match", False) else ""
            duration_indicator = ""
            if target_duration_ms is not None and candidate.get("duration_delta_ms") is not None:
                duration_indicator = f", Duration Δ: {candidate['duration_delta_ms']}ms"
            logger.info(
                f"  {i}. {os.path.basename(candidate['filename'])} "
                f"from {candidate['username']} - "
                f"Format: {format_type}, "
                f"Cleanliness: {candidate['cleanliness']:.1f}, "
                f"Size: {candidate['size']:,} bytes{duration_indicator}{album_indicator}"
            )
    else:
        logger.info("No valid candidates found")

    return all_candidates, rejection_reasons

