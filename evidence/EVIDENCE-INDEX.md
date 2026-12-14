# Evidence Index — Real-Time Streaming & Data Engineering Pipelines

Supporting evidence for the project. All charts are generated from the
Python simulation in `../src/` running on **simulated** event data — they
are not measurements from a live production system. Regenerate everything
with:

```bash
python evidence/generate_evidence.py
```

| File | What it shows | Suggested caption |
|---|---|---|
| `01-architecture.png` | Production architecture design: IoT / clickstream / transaction sources → Apache Kafka (schema registry, exactly-once producers) → Spark Structured Streaming → Delta Lake, Snowflake + dbt, and live dashboards, with a dead-letter queue and Airflow orchestration. | "Figure 1 — Production architecture design (Kafka + Spark Structured Streaming on AWS). The running demo uses simulated data; this diagram is the deployment design." |
| `02-pipeline-flow.png` | The six processing stages every event passes through — Ingest → Validate → Deduplicate → Watermark → Aggregate → Serve — with invalid events diverted to the dead-letter queue. | "Figure 2 — Processing stages. Every event receives exactly one disposition: accepted, rejected to the DLQ, duplicate, or late-dropped." |
| `03-throughput-latency.png` | Results of an actual simulation run: 30,000 simulated events over 10 virtual minutes at 50 events/second. 27,270 accepted, 861 rejected to the DLQ, 634 duplicates dropped, 1,235 late-dropped; data-quality score 90.9%. | "Figure 3 — Simulated throughput and event dispositions from a 30,000-event run of the Python stream processor (simulated data)." |
| `04-test-results.png` | Unit-test results for `tests/test_stream_processor.py`: 10 tests covering windowed aggregation, validation/DLQ, deduplication, watermark/late events, and an end-to-end simulation. All passing. | "Figure 4 — Unit tests: 10 passed. Tests cover aggregation windows, validation and the dead-letter queue, exactly-once deduplication, and late-event handling." |
| `test-output.txt` | Captured `unittest` console output backing Figure 4. | "Raw test output corresponding to Figure 4." |
| `generate_evidence.py` | The script that produces all of the above from the simulation code, so every figure is reproducible. | "Evidence generation script — all figures are reproducible from the project code." |

## Still to add (personal evidence)

- Screenshot of the GitHub repository page:
  https://github.com/Thiru2646/real-time-streaming-data-pipelines
- Screenshot of the live website with the streaming dashboard running:
  https://thiru2646.github.io/real-time-streaming-data-pipelines/
