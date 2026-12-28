# Plan

**Goal:** a live dashboard of Wikipedia activity, fed by a pipeline that can be killed and restarted without corrupting the numbers.

**Dashboard:** edits per minute by wiki, hottest pages in the last 10 minutes, bots vs humans.

| Phase | Build | Done when |
|---|---|---|
| 1. Peek | Read the feed | Events print |
| 2. Kafka | Producer, 3-partition topic | A console consumer reads events back |
| 3. Bronze | Spark stream to Delta | Kill and restart: resumes, no duplicate offsets |
| 4. Silver + gold | Parse, dedup on `meta.id`, watermark on `meta.dt`, windows, bad-record table | Counts stay right with duplicate and late events |
| 5. Dashboard | Streamlit on gold | Numbers move live |
| 6. Break + tune | Build up lag, read Spark UI, fix small files | Before/after numbers written down |
| 7. Ship | pytest, GitHub Actions, Databricks bundle | Merge to main deploys |

Phases 1-6 run locally. Phase 7 moves the transforms to Databricks Free Edition, reading exported raw files with `AvailableNow`.

Side exercise (separate from this repo): Spark tuning on `samples.tpch`.
