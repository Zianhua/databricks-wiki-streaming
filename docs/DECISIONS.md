
# Decisions

| Decision                                  | Why                                                                                        |
| ----------------------------------------- | ------------------------------------------------------------------------------------------ |
| Spark 4.1.1 + Delta 4.3.0                 | Delta's compatibility table lists 4.3.x with Spark 4.0.x and 4.1.x. Upgrade both together. |
| Kafka connector version = PySpark version | Mismatches fail at runtime.                                                                |
| Kafka 4.1.2, single broker, KRaft         | Enough for learning. No replication, so no broker failover.                                |
| Everything in Docker                      | Avoids Spark-on-Windows setup (winutils).                                                  |
| Delta data in a named volume              | Avoids slow and flaky bind mounts on Windows.                                              |
| 3 partitions, key `wiki:title`          | Keeps one page's events in order and spreads load better than `wiki` alone.              |
| Bronze stores the raw string              | Parsing bugs can be fixed by reprocessing.                                                 |
| Canary events dropped at the producer     | They are Wikimedia's synthetic health checks.                                              |
| 30s trigger on bronze                     | Fewer small files than a short trigger.                                                    |

## Known limits

- Producer resume position is in memory. Restarting it leaves a gap.
- A reconnect can replay events. Silver dedups on `meta.id`.
- Spark 4.1.1: restart can fail with an NPE in KafkaMicroBatchStream.metrics (apache/spark issue #55236). Seen twice. Rerun the job.
