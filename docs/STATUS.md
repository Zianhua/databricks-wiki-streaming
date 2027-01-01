# Status
_Last updated: 2026-12-31_

**Current phase:** 4 (silver + gold), nearly done. Phases 1-3 done.
Left in Phase 4: run streaming gold, test late events, wrap up.

**Pipeline so far**

| Script | Reads | Writes | Checkpoint |
|---|---|---|---|
| src/bronze_try.py | Kafka `wiki.recentchange` | /data/play2 | /data/checkpoints/play2 |
| src/silver_stream.py (good rows) | /data/play2 | /data/silver_dedupe | /data/checkpoints/silver_deduped |
| src/silver_stream.py (bad rows) | /data/play2 | /data/silver_bad | /data/checkpoints/silver_bad |
| src/gold_stream.py (not run yet) | /data/silver_dedupe | /data/gold_stream | /data/checkpoints/gold_stream |

Practice scripts: check_try.py, silver_try.py and gold_try.py (batch versions), split_try.py, find_dupe.py, bad_try.py, checkinglogs.py.

**Verified (pasted output, on the first PC):**
- Docker image builds, 5 unit tests pass, peek.py prints live events
- Kafka 4.1.2 healthy, topic has 3 partitions, console consumer reads events back
- Bronze restart after Ctrl+C and after `docker kill`: resumes, 0 missing offsets, 0 duplicates
- Bronze 30s trigger and `maxOffsetsPerTrigger` 200000: 199,998 rows and 3 files per batch, about 30s apart
- Silver is incremental: 347,197 -> 347,226 -> 2,347,206 rows, matching bronze's new rows exactly
- Streaming dedup: 2,347,206 in, 2,347,205 out. The removed row is a real duplicate `meta.id`
- Outer `$.id` is not unique: 342,579 distinct in 347,197 events, and NULL on some log events
- Bad-record rule works on 4 hand-made rows (1 good, 3 bad). Real stream: 2,347,205 good, 0 bad
- Batch gold: 183,975 edits -> 8,402 rows (edits per minute by wiki)

**Not verified:**
- src/gold_stream.py (given, no output pasted)
- What the watermark does to late events
- Bad-record table catching a broken row in the real stream (test skipped)
- Gold counts sum back to the number of edits (check skipped)
- Prebuilt bronze.py
- Push to GitHub (Zianhua/databricks-wiki-streaming)

**Broken / blocked:** Spark 4.1.1 can throw a NullPointerException when bronze restarts. Rerun it.

**Moving to a second machine:** code travels by git. Kafka events, Delta tables and checkpoints do not, because they live in Docker volumes on the first PC. Collect fresh data there, so row counts will differ from the ones above.
1. Install Git and Docker Desktop, and start Docker Desktop.
2. Clone the repo, `copy .env.example .env`, `docker compose build producer`.
3. `docker compose up -d producer`, then run bronze_try.py for about 15 minutes with the producer still running. A new bronze stream starts from the newest events, not old ones.
4. Ctrl+C, `docker compose stop producer`, then run silver_stream.py, then gold_stream.py, in that order.

Stop the producer when done for the day. Left running from Dec 29 to 31, it built up about 7.25M unread events on the first PC.

**Learning check:** Phases 1-3 quiz done 2026-12-30. Retest: checkpoint vs Delta log, dedup on `meta.id`, missing-offset formula, service vs image vs container, why we bucket on event time.

**Open decision:** save the producer's last event ID to a volume so a restart leaves no gap. Not built. Suggested for after Phase 4.

**Next:** set up the second machine, run src/gold_stream.py, and compare the newest minute in gold to the newest edit in silver. Then the late-event test. Phase 5 also needs gold for hottest pages and bots vs humans.
