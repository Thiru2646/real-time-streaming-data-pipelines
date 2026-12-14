# Real-Time Streaming & Data Engineering Pipelines

A real-time data engineering platform that ingests high-velocity event
streams — IoT sensor readings, website clickstream, and financial
transactions — validates and processes them with stream-processing
semantics (event-time windows, watermarking, exactly-once deduplication,
dead-letter queue), and serves live analytics.

**Live demo:** https://thiru2646.github.io/real-time-streaming-data-pipelines/
**Repository:** https://github.com/Thiru2646/real-time-streaming-data-pipelines

> **Simulated data notice:** the interactive dashboard and the Python code
> in this repository run on **simulated** event streams generated in the
> browser / by `src/event_producer.py`. They are not connected to live
> sensors, websites, or payment systems. Apache Kafka, Spark Structured
> Streaming, Delta Lake, Snowflake, and AWS form the **production design**
> (see `src/spark_pipeline.py`); no production cluster is deployed as part
> of this project.

## What the pipeline does

Every event passes through six stages and receives exactly one disposition:

1. **Ingest** — events from all sources are normalised into a common
   envelope (`event_id`, `event_type`, `source_id`, `event_time`,
   `ingest_time`, `payload`).
2. **Validate** — schema, type, range, and enum checks. Invalid events are
   diverted to a **dead-letter queue** with machine-readable reason codes
   instead of corrupting aggregates.
3. **Deduplicate** — sources deliver at-least-once; the processor remembers
   seen `event_id` values so aggregates reflect **exactly-once** semantics.
4. **Watermark** — a watermark (newest event time minus allowed lateness)
   decides how late an event may arrive and still count. Later events are
   counted as late-dropped rather than reopening closed windows.
5. **Aggregate** — one-minute **event-time tumbling windows** per event
   type: counts, unique sources, average temperature/humidity, maximum
   vibration, purchases and revenue, transaction totals.
6. **Serve** — finalised windows are published to the serving layer
   (Delta Lake / Snowflake in the production design; the live dashboard in
   the demo).

## Production architecture (design)

```
IoT gateways ─┐
Web/app SDKs ─┼─► Apache Kafka ─► Spark Structured Streaming ─┬─► Delta Lake (S3, bronze→silver→gold)
Payment APIs ─┘   schema registry   validate → DLQ             ├─► Snowflake + dbt (BI serving)
                  exactly-once      dedupe, windows,           ├─► Dead-letter topic
                  producers         watermark                  └─► Live dashboards / alerts

Airflow orchestrates backfills, dbt transformations, and data-quality
checks. AWS hosts the platform (MSK for Kafka, EMR/EKS for Spark, S3 for
Delta Lake), provisioned with Terraform/CDK.
```

## Repository structure

```
real-time-streaming-data-pipelines/
├── index.html                  # Tailwind website + interactive simulated dashboard
├── README.md                   # this file
├── REPORT.md                   # full project report
├── CONCEPT-APP-DOCUMENT.pdf    # concept & app document (PDF)
├── requirements.txt
├── .gitignore
├── src/
│   ├── __init__.py
│   ├── event_producer.py       # simulated IoT / clickstream / transaction events
│   ├── data_quality.py         # schema + range validation, quality counters
│   ├── stream_processor.py     # validation, DLQ, dedupe, watermarked windows
│   └── spark_pipeline.py       # production Kafka + Spark design (reference code)
├── tests/
│   └── test_stream_processor.py  # 10 unit tests
├── data/
│   └── sample_events.csv       # 200 sample simulated events
└── evidence/
    ├── 01-architecture.png
    ├── 02-pipeline-flow.png
    ├── 03-throughput-latency.png
    ├── 04-test-results.png
    ├── EVIDENCE-INDEX.md
    ├── generate_evidence.py
    └── test-output.txt
```

## Run the code

No third-party packages are needed for the simulation and tests
(Python 3.10+ standard library only).

```bash
# Run the stream-processing simulation (15,000 simulated events)
cd src && python stream_processor.py

# Run the unit tests (10 tests)
python -m unittest discover -s tests -v

# Regenerate the evidence diagrams (needs matplotlib)
python evidence/generate_evidence.py
```

## Simulation results

A 30,000-event run (10 virtual minutes at 50 events/second, including
deliberately injected corrupt, duplicate, and late events) produced:

| Disposition | Events |
|---|---:|
| Accepted into windows | 27,270 |
| Rejected to dead-letter queue | 861 |
| Duplicates dropped (exactly-once) | 634 |
| Late-dropped (beyond watermark) | 1,235 |
| **Data-quality score** | **90.9%** |

## Tech stack

Python · Apache Kafka · Apache Spark Structured Streaming · Delta Lake ·
Snowflake · dbt · Apache Airflow · AWS (MSK, EMR/EKS, S3) · Tailwind CSS

## Author

Thirupathi Reddy — MSc Computer Science, University of East London
(expected January 2027), based in London.
GitHub: https://github.com/Thiru2646
