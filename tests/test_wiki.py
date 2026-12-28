import json
from itertools import islice

import wiki


def test_parse_lines_pairs_id_with_data_and_keeps_utf8():
    lines = [b":ok", b"event: message", b"id: abc", 'data: {"title": "孙悟空"}'.encode(), b""]
    assert list(wiki.parse_lines(lines)) == [("abc", '{"title": "孙悟空"}')]


def test_inspect_builds_page_key():
    raw = json.dumps({"wiki": "enwiki", "title": "Singapore", "meta": {"domain": "en.wikipedia.org"}})
    assert wiki.inspect(raw) == ("enwiki:Singapore", False)


def test_inspect_flags_canary():
    assert wiki.inspect('{"meta": {"domain": "canary"}}') == (None, True)


def test_inspect_keeps_bad_payloads():
    assert wiki.inspect("not json") == (None, False)
    assert wiki.inspect("[1]") == (None, False)


class FakeResponse:
    def __init__(self, lines):
        self.lines = lines

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def raise_for_status(self):
        pass

    def iter_lines(self):
        return iter(self.lines)


def test_reconnect_resumes_from_last_event_id(monkeypatch):
    seen_headers = []
    batches = [[b"id: 1", b"data: a"], [b"id: 2", b"data: b"]]

    def fake_get(url, headers, **kwargs):
        seen_headers.append(dict(headers))
        return FakeResponse(batches.pop(0))

    monkeypatch.setenv("WIKI_CONTACT", "test@example.com")
    monkeypatch.setattr(wiki.requests, "get", fake_get)
    monkeypatch.setattr(wiki.time, "sleep", lambda _: None)

    assert list(islice(wiki.stream_events(), 2)) == ["a", "b"]
    assert seen_headers[1]["Last-Event-ID"] == "1"
