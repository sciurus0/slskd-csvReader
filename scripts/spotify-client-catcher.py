#!/usr/bin/env python3
"""Catch Spotify's login reply on this computer and hand it to the desk.

Spotify sends the reply to 127.0.0.1 on the computer where you sign in.
The desk itself runs on HarveyMCP, so this listener has to run here.
"""

from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen

HOST = "127.0.0.1"
PORT = 8765
DESKS = [
    item.strip().rstrip("/")
    for item in os.environ.get(
        "CSVREADER_URLS",
        "http://192.168.0.196:8766,http://100.87.87.39:8766,http://127.0.0.1:8766",
    ).split(",")
    if item.strip()
]


def _page(title: str, body: str) -> bytes:
    html = (
        "<!DOCTYPE html><html><head><meta charset='utf-8'><title>"
        + title
        + "</title></head><body><p>"
        + body
        + "</p></body></html>"
    )
    return html.encode("utf-8")


def _hand_off(code: str, state: str) -> tuple[int, str]:
    payload = json.dumps({"code": code, "state": state}).encode("utf-8")
    last = "The desk did not answer."
    for desk in DESKS:
        request = Request(
            desk + "/api/spotify/login-finish",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(request, timeout=20) as response:
                raw = response.read().decode("utf-8", errors="replace")
                data = json.loads(raw) if raw else {}
                if data.get("ok"):
                    return 200, "Signed in. You can close this window and return to Playlist Downloader."
                return 200, str(data.get("detail") or "Spotify sign-in did not finish.")
        except HTTPError as exc:
            if exc.code == 404:
                last = "This sign-in was not started by the desk."
                continue
            try:
                detail = json.loads(exc.read().decode("utf-8", errors="replace"))
                last = str(detail.get("detail") or last)
            except (OSError, json.JSONDecodeError, AttributeError):
                last = "Spotify sign-in did not finish."
            return 200, last
        except (URLError, TimeoutError, json.JSONDecodeError):
            last = "Could not reach the desk from this computer."
            continue
    return 200, last


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: object) -> None:
        return

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path in ("/health", "/"):
            body = b"ok"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if parsed.path != "/callback":
            self.send_response(404)
            self.end_headers()
            return
        query = parse_qs(parsed.query)
        code = (query.get("code") or [""])[0]
        state = (query.get("state") or [""])[0]
        error = (query.get("error") or [""])[0]
        if error or not code or not state:
            message = "Spotify sign-in was cancelled." if error else "Spotify did not return a sign-in code."
        else:
            _status, message = _hand_off(code, state)
        body = _page("Spotify", message)
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Listening on http://{HOST}:{PORT}/callback", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
