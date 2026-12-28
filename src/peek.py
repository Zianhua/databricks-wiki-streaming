"""Phase 1: print 20 live events so you can see their shape."""
import json
from itertools import islice

from wiki import inspect, stream_events

for raw in islice((r for r in stream_events() if not inspect(r)[1]), 20):
    event = json.loads(raw)
    meta = event["meta"]
    print(meta["dt"], meta["id"], event.get("wiki"), event.get("type"),
          "bot" if event.get("bot") else "human", event.get("title"), sep=" | ")
