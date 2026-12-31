
# Status

_Last updated: 2026-12-29_

**Current phase:** 4 (silver + gold), not started. Phases 1-3 done.

**Verified:**

- Docker image builds, 5 unit tests pass
- peek.py prints live events
- Kafka 4.1.2 healthy, topic wiki.recentchange has 3 partitions, console consumer reads events back
- src/bronze_try.py: Kafka -> Delta (/data/play2, checkpoint /data/checkpoints/play2)
- Restart after Ctrl+C and after `docker kill`: resumes, 0 missing offsets (347,197 rows)
- Duplicates: 0 after the Ctrl+C restart

**Not verified:**

- Push to GitHub (Zianhua/databricks-wiki-streaming)

**Broken / blocked:** Spark 4.1.1 can throw an NPE on restart. Rerunning got past it.

**Next:** Phase 4. Parse the bronze JSON into columns.
