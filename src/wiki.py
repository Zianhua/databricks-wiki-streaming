"""Read Wikimedia's recentchange stream (Server-Sent Events)."""
import json
import logging
import os
import time

import requests

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
log = logging.getLogger("wiki")


def user_agent() -> str:
    contact = os.environ.get("WIKI_CONTACT", "").strip()
    if not contact:
        raise SystemExit("Set WIKI_CONTACT (your email or GitHub URL) in .env")
    return f"wiki-stream-learning/0.1 ({contact})"


def parse_lines(lines):
    """Turn SSE byte lines into (sse_id, raw_json) pairs."""
    sse_id = None
    for line in lines:
        text = line.decode("utf-8", errors="replace")
        if text.startswith("id: "):
            sse_id = text[4:]
        elif text.startswith("data: "):
            yield sse_id, text[6:]


def inspect(raw: str):
    """Return (partition_key, is_canary). Unreadable payloads are kept, not dropped."""
    try:
        event = json.loads(raw)
        if event.get("meta", {}).get("domain") == "canary":
            return None, True
        return f"{event.get('wiki')}:{event.get('title')}", False
    except (ValueError, AttributeError):
        return None, False


def stream_events():
    """Yield raw events forever. Reconnects and resumes from the last event seen.

    The resume position lives in memory only, so restarting the process leaves a gap.
    """
    headers = {"User-Agent": user_agent(), "Accept": "text/event-stream"}
    backoff = 1
    while True:
        try:
            with requests.get(URL, headers=headers, stream=True, timeout=(10, 60)) as response:
                response.raise_for_status()
                for sse_id, raw in parse_lines(response.iter_lines()):
                    yield raw
                    if sse_id:
                        headers["Last-Event-ID"] = sse_id
                    backoff = 1
            log.info("Stream closed by server, reconnecting")
        except requests.RequestException as exc:
            log.warning("Stream error: %s", exc)
        time.sleep(backoff)
        backoff = min(backoff * 2, 60)
