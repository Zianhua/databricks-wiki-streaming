
# Status

_Last updated: 2026-12-28_

**Current phase:** 2 (in progress)

**Written:** code for phases 1-3.

**Verified:** Docker build, 5 unit tests, live Wikimedia feed (phase 1 done), Kafka starts, topic `wiki.recentchange` has 3 partitions, producer queues events (~40/s).

**Not verified:** reading events back from Kafka, Spark + Delta end to end.

**Broken / blocked:** nothing known.

**Next:** read events back with a console consumer to finish phase 2.
