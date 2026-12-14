# Real-Time Streaming & Data Engineering Pipelines

**Author:** Thirupathi Reddy
**Programme:** MSc Computer Science, University of East London
**Live demo:** https://thiru2646.github.io/real-time-streaming-data-pipelines/
**Repository:** https://github.com/Thiru2646/real-time-streaming-data-pipelines

> **Data notice:** all event data in the demo, the Python simulation, and
> the results reported here is **simulated**. The system is not connected
> to live sensors, websites, or payment networks. Apache Kafka, Spark
> Structured Streaming, Delta Lake, Snowflake, and AWS constitute the
> production design; no production cluster was deployed for this project.

---

## Abstract

Modern organisations generate data continuously — IoT sensors report
several times a minute, websites emit a clickstream of user actions, and
payment systems process transactions around the clock. Traditional batch
pipelines, which load and transform data in scheduled runs hours later,
cannot support decisions that must be made in seconds: detecting a failing
machine, reacting to a fraud pattern, or showing a business its current
trading position. This project designs and demonstrates a real-time
streaming data engineering platform that ingests high-velocity events from
three representative sources (IoT sensors, clickstream, and financial
transactions), validates them against a schema, removes duplicates to
achieve exactly-once semantics, aggregates them into event-time windows
governed by a watermark, diverts invalid records to a dead-letter queue,
and serves the results to live analytics dashboards. The processing
semantics are implemented and unit-tested in dependency-free Python, an
interactive web dashboard visualises the pipeline running on a simulated
stream, and the production architecture — Apache Kafka for ingestion,
Spark Structured Streaming for processing, Delta Lake and Snowflake for
serving, dbt for transformations, Airflow for orchestration, all on AWS —
is specified in full, including reference Spark code. In a 30,000-event
simulation with deliberately injected corrupt, duplicate, and late events,
the processor accepted 27,270 events into windowed aggregates, rejected
861 to the dead-letter queue, dropped 634 duplicates and 1,235
beyond-watermark late events, for a data-quality score of 90.9%. Ten unit
tests covering aggregation, validation, deduplication, and late-data
handling all pass.

**Keywords:** stream processing; data engineering; Apache Kafka; Spark
Structured Streaming; event-time processing; watermarking; exactly-once
semantics; data quality; dead-letter queue; Delta Lake.

---

## 1. Introduction

Data engineering has shifted over the past decade from batch-first to
streaming-first. The drivers are familiar: sensors and devices that report
continuously, digital products whose users expect immediate feedback, and
operational decisions — fraud checks, inventory, dynamic pricing,
equipment monitoring — whose value decays within minutes. A nightly batch
job that reports yesterday's machine vibration or last hour's checkout
failures is, for these use cases, simply too late.

Building a streaming pipeline is, however, substantially harder than
building a batch one. Events arrive out of order, duplicated, late, and
sometimes corrupt. Clocks on edge devices drift. Networks partition and
then deliver a backlog all at once. Consumers crash and restart. A correct
streaming system must define precise semantics for all of these cases:
what counts as "on time", how duplicates are suppressed, what happens to
bad records, and how the system recovers without losing or double-counting
data.

This project addresses that problem end to end. It defines a common event
envelope for three heterogeneous sources, implements the core
stream-processing semantics (validation with a dead-letter queue,
exactly-once deduplication, event-time tumbling windows, watermark-based
late-data handling) in testable Python, visualises the running pipeline in
an interactive dashboard, and specifies the production architecture that
would run the same semantics at scale on Kafka and Spark Structured
Streaming.

## 2. Problem Statement

Organisations that collect event data face four recurring problems:

1. **Latency.** Batch pipelines deliver data hours after the events occur,
   so dashboards and alerts describe the past rather than the present.
2. **Data quality.** Real event streams contain missing fields,
   out-of-range sensor readings, wrong types, and malformed payloads. If
   these enter aggregates unchecked, every downstream number is suspect,
   and the corruption is almost impossible to remove after the fact.
3. **Duplicates and disorder.** Distributed sources deliver at-least-once:
   retries and reconnects produce duplicate events, and buffered devices
   deliver events minutes after they happened. Naïve counting therefore
   over-counts, and arrival-time aggregation attributes events to the
   wrong period.
4. **Operability.** When something goes wrong — a bad deploy, a broken
   sensor fleet, a schema change — operators need visibility into
   throughput, latency, rejection reasons, and lag, plus a safe place
   (a dead-letter queue) where bad records wait for inspection and replay
   instead of being silently dropped or silently accepted.

The aim of this project is a pipeline design and working demonstration
that solves all four: low-latency processing, validation before
aggregation, exactly-once event-time semantics, and built-in observability.

## 3. Aims and Objectives

**Aim.** To design, implement, and evaluate a real-time streaming data
engineering pipeline that turns high-velocity, imperfect event streams
into trustworthy, low-latency analytics.

**Objectives:**

1. Define a common event envelope and schemas for IoT, clickstream, and
   transaction events.
2. Implement schema/range validation with a dead-letter queue and
   machine-readable rejection reasons.
3. Implement exactly-once deduplication over at-least-once delivery.
4. Implement event-time tumbling-window aggregation with watermark-based
   late-data handling.
5. Build an interactive dashboard visualising throughput, pipeline stages,
   data-quality counters, and an event log on a simulated stream.
6. Specify the production architecture (Kafka, Spark Structured Streaming,
   Delta Lake, Snowflake, dbt, Airflow, AWS) and express it as reference
   code.
7. Validate the implementation with unit tests and a quantified
   simulation run.

## 4. Background and Literature

### 4.1 Batch, Lambda, and Kappa architectures

The classical approach to large-scale data processing is batch: collect
data, then process it in scheduled jobs (e.g. nightly ETL into a
warehouse). Batch is simple and re-runnable but inherently stale. The
**Lambda architecture** (Marz & Warren, 2015) combined a batch layer for
correctness with a speed layer for low latency, at the cost of maintaining
every computation twice. The **Kappa architecture** (Kreps, 2014) argues
that a single stream-processing system with a replayable log (Kafka) can
serve both purposes: reprocessing history is just replaying the log with
new code. Modern platforms largely follow the Kappa/streaming-first model,
with batch retained for backfills and heavy transformations — the approach
adopted here, with Airflow-orchestrated batch jobs complementing the
streaming core.

### 4.2 Apache Kafka as the ingestion backbone

Apache Kafka is a distributed, append-only event log designed for
high-throughput, fault-tolerant streaming (Kreps, Narkhede & Rao, 2011;
Apache Kafka documentation). Producers publish events to topics;
consumers read them in order within partitions, track their position with
offsets, and can replay from any retained point. Kafka's exactly-once
producer semantics and transactions, combined with a schema registry that
enforces Avro/JSON-schema contracts at publish time, make it the standard
ingestion layer for streaming platforms. In this design, each source type
publishes to its own topic, and invalid records discovered downstream are
written to a dead-letter topic.

### 4.3 Spark Structured Streaming

Spark Structured Streaming (Armbrust et al., 2018; Apache Spark
documentation) treats a stream as an unbounded table and lets developers
write familiar DataFrame queries that the engine executes incrementally in
micro-batches (or continuous mode). It provides the exact primitives this
project needs: event-time windowed aggregation, watermarking to bound
state and handle late data, `dropDuplicatesWithinWatermark` for
exactly-once deduplication, checkpointing for fault-tolerant recovery,
and exactly-once sinks such as Delta Lake. The Python simulation in this
project deliberately mirrors these semantics so the design and the demo
behave identically.

### 4.4 Event time, watermarks, and late data

Stream-processing theory (Akidau et al., 2015, the Dataflow model)
distinguishes **event time** (when something happened) from **processing
time** (when the system saw it). Correct aggregation uses event time, but
the system can never be sure all events for a window have arrived. A
**watermark** is the system's estimate of completeness: "events with
event-time before T are no longer expected." Data arriving behind the
watermark is late; systems either drop it, allow a grace period (allowed
lateness), or emit updates. This project implements allowed lateness of
two minutes in the design (configurable in the simulation), after which
events are counted as late-dropped and windows are finalised for serving.

### 4.5 Data quality and the dead-letter queue

Data-quality practice in production pipelines (e.g. dbt tests, Great
Expectations, schema registries) converges on one principle: validate as
early as possible, and never let invalid data silently enter aggregates.
Records that fail validation go to a **dead-letter queue** with the reason
attached, enabling root-cause fixes at the source and replay after
correction. This project applies schema, type, range, and enum checks to
every event and records a reason-code histogram for observability.

### 4.6 Storage and serving: Delta Lake, Snowflake, dbt

Streaming outputs need a serving layer that supports both appends and
corrections. **Delta Lake** (Armbrust et al., 2020) brings ACID
transactions, schema enforcement, and time travel to data lakes on object
storage, organised in bronze (raw), silver (cleaned), and gold
(aggregated) layers. **Snowflake** provides the SQL/BI serving layer, and
**dbt** manages tested, version-controlled transformations on top.
**Airflow** orchestrates the batch side: backfills, dbt runs, and
scheduled data-quality checks.

## 5. System Design

### 5.1 Event model

All sources are normalised into a common envelope:

| Field | Meaning |
|---|---|
| `event_id` | Globally unique identifier; the deduplication key |
| `event_type` | `iot_sensor`, `clickstream`, or `transaction` |
| `source_id` | Device, session, or terminal that produced the event |
| `event_time` | Epoch seconds when the event happened at the source |
| `ingest_time` | Epoch seconds when the pipeline received it |
| `payload` | Source-specific measurements |

Payloads: IoT events carry `temperature_c`, `humidity_pct`, and
`vibration_mm_s`; clickstream events carry `action` (page_view, click,
add_to_cart, purchase), `page`, `user_id`, and `amount_gbp` for purchases;
transactions carry `amount`, `currency`, `merchant_category`, and
`card_present`. The gap between `event_time` and `ingest_time` is what
makes late data measurable.

### 5.2 Processing stages

1. **Ingest.** Kafka topics per source type, schema-registry enforced,
   exactly-once producers. (Simulation: `SimulatedEventProducer`.)
2. **Validate.** Envelope, payload, range, enum, and temporal checks.
   Failures go to the dead-letter queue with reason codes such as
   `missing_field:amount` or `out_of_range:temperature_c`.
   (`data_quality.py`.)
3. **Deduplicate.** Recently seen `event_id` values are remembered
   (bounded LRU state in the simulation; Spark state store in
   production). Repeats are dropped and counted.
4. **Watermark.** Watermark = newest event time seen − allowed lateness
   (2 minutes). Events behind the watermark are late-dropped and counted;
   events within the allowance still update their window.
5. **Aggregate.** One-minute event-time tumbling windows per event type:
   count, unique sources, average temperature and humidity, maximum
   vibration, purchases and purchase revenue, transaction total.
6. **Serve.** Finalised windows (window end behind the watermark) are
   published to Delta Lake gold tables and Snowflake for dashboards;
   quality counters feed observability and alerting.

### 5.3 Production architecture

IoT gateways, web/app SDKs, and payment APIs publish to Kafka (AWS MSK).
Spark Structured Streaming (EMR/EKS) runs the validation, deduplication,
windowing, and aggregation query with checkpointing to S3, writing
finalised windows to Delta Lake and invalid records to a dead-letter
topic. Airflow schedules dbt transformations from gold tables into
Snowflake, backfills, and data-quality checks. Infrastructure is
provisioned with Terraform/CDK; metrics (throughput, consumer lag,
rejection reasons, watermark delay) are exported for dashboards and
alerts. Backpressure is handled by Kafka's buffering plus Spark's
rate controls (`maxOffsetsPerTrigger`), so a downstream slowdown creates
lag that is visible and recoverable rather than data loss.

### 5.4 Design decisions and trade-offs

- **Validate before aggregating.** Once corrupt data enters a running sum
  it cannot be removed; validation is therefore the first stage, even
  though it costs CPU per event.
- **Exactly-once via deduplication + idempotent sinks**, rather than
  relying on producers alone, because duplicates can also arise from
  consumer restarts and replays.
- **Bounded lateness.** Waiting forever for late data would keep windows
  open indefinitely and state unbounded. Two minutes balances correctness
  against freshness and state size; the late-dropped counter makes the
  cost visible.
- **Kappa-style single streaming core** with batch only for backfills and
  dbt modelling, avoiding Lambda's duplicated logic.

## 6. Implementation

The repository contains four Python modules. `event_producer.py` generates
simulated events for the three sources on a virtual clock, deliberately
injecting configurable rates of corrupt events (3%), duplicates (2%), and
late arrivals (5%) so every defensive mechanism is exercised.
`data_quality.py` implements validation as pure functions returning
machine-readable reason codes, plus running quality counters.
`stream_processor.py` implements the stateful semantics — DLQ,
deduplication with bounded state, watermarking, and windowed aggregation —
with no third-party dependencies, so behaviour is precisely unit-testable.
`spark_pipeline.py` expresses the identical logic as a Spark Structured
Streaming query (Kafka source, validation split to a dead-letter topic,
`withWatermark`, `dropDuplicatesWithinWatermark`, windowed aggregation,
Delta Lake sink with checkpointing) and is clearly labelled as the
production design reference rather than a deployed system.

The website (`index.html`, Tailwind CSS) presents the project and embeds
an interactive dashboard that runs the same pipeline logic in the browser
on a simulated stream: events-per-second chart, pipeline-stage visualiser
(Ingest → Validate → Transform → Aggregate → Serve), throughput, latency,
and data-quality counters, start/pause controls, and a live event log
showing accepted, rejected, duplicate, and late events. A simulated-data
notice is displayed with the demo.

## 7. Testing

Ten unit tests (`tests/test_stream_processor.py`, Python `unittest`, no
dependencies) cover:

- **Windowed aggregation** — events fall into correct tumbling windows;
  averages and totals are exact; aggregates are separated by event type.
- **Validation and DLQ** — out-of-range, missing-field, negative-amount,
  and unknown-type events are rejected with the right reason codes and
  never reach aggregates.
- **Deduplication** — the same `event_id` delivered three times is counted
  exactly once.
- **Late events and watermark** — events within allowed lateness update
  their window; events beyond the watermark are late-dropped; finalised
  windows are exactly those behind the watermark.
- **End-to-end simulation** — 5,000 simulated events: dispositions sum to
  the input count, every category is exercised, and the quality score and
  DLQ size are consistent.

All 10 tests pass (see `evidence/04-test-results.png` and
`evidence/test-output.txt`).

## 8. Results

A simulation run of 30,000 events over 10 virtual minutes at 50
events/second, with the default fault injection (3% corrupt, 2%
duplicate, 5% late with delays up to 10 minutes), produced:

| Disposition | Events | Share |
|---|---:|---:|
| Accepted into windows | 27,270 | 90.9% |
| Rejected to dead-letter queue | 861 | 2.9% |
| Duplicates dropped | 634 | 2.1% |
| Late-dropped (beyond watermark) | 1,235 | 4.1% |

The data-quality score (accepted ÷ received) was **90.9%**, and 36
window/type aggregates were produced. The most common rejection reasons
were out-of-range temperature readings (382) and wrong-typed fields (101),
consistent with a faulty-sensor scenario. Every injected fault category
was caught by the intended mechanism: no corrupt event entered an
aggregate, no duplicate was double-counted, and no beyond-watermark event
reopened a finalised window. Throughput and disposition charts are in
`evidence/03-throughput-latency.png`.

These results validate the *semantics* of the design. They are not
performance benchmarks of Kafka or Spark, and the event rates are those of
the simulation, not a production load test.

## 9. Limitations

- **Simulated data.** All events are generated; distributions are
  plausible but not calibrated against a real sensor fleet, website, or
  payment network. Conclusions are about pipeline behaviour, not about any
  real-world phenomenon.
- **Production design, not deployment.** Kafka, Spark, Delta Lake,
  Snowflake, and AWS are specified and expressed as reference code, but
  no cluster was provisioned; throughput, latency, and cost at production
  scale are therefore unmeasured.
- **Single-node simulation.** The Python processor is single-threaded with
  in-memory state. Partitioning, state-store scaling, and failure recovery
  are addressed by the Spark design, not demonstrated.
- **Fixed schemas.** Schema evolution (adding fields, versioning) is
  handled by the schema-registry design but not implemented in the
  simulation.
- **No security implementation.** Authentication, encryption, PII
  handling, and access control are production requirements noted in the
  design, not built here.

## 10. Future Work

1. Deploy the Spark pipeline against a real Kafka cluster (e.g. AWS MSK)
   with the simulated producer as a load generator, and benchmark
   throughput, latency, and recovery.
2. Add schema-registry integration with backward/forward compatibility
   checks and schema-evolution tests.
3. Implement stream–stream and stream–table joins (e.g. enriching
   transactions with customer profiles) and session windows for
   clickstream analysis.
4. Add anomaly detection on windowed aggregates (e.g. vibration spikes,
   purchase-rate drops) with alerting.
5. Build the dbt model layer and Airflow DAGs for backfills and
   data-quality checks, with data contracts between teams.
6. Add exactly-once end-to-end verification, chaos testing (broker and
   executor failures), and cost monitoring.

## 11. Conclusion

This project demonstrates a complete real-time streaming data engineering
pipeline: a common event model for heterogeneous sources, validation with
a dead-letter queue so bad data can never poison aggregates, exactly-once
deduplication over at-least-once delivery, event-time windowed aggregation
governed by a watermark, and observability through quality counters and
reason-code histograms. The semantics are implemented and tested in
Python, visualised in an interactive dashboard, and mapped onto a
production architecture of Kafka, Spark Structured Streaming, Delta Lake,
Snowflake, dbt, Airflow, and AWS. The central lesson is that streaming
correctness is mostly about defining what happens to imperfect data —
corrupt, duplicate, and late events — and the design here makes each of
those cases explicit, counted, and recoverable.

## References

- Akidau, T., Bradshaw, R., Chambers, C., Chernyak, S., Fernández-Moctezuma,
  R. J., Lax, R., McVeigh, S., Mills, D., Perry, F., Schmidt, E., & Whittle,
  S. (2015). The Dataflow Model: A Practical Approach to Balancing
  Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order
  Data Processing. *Proceedings of the VLDB Endowment*, 8(12), 1792–1803.
- Apache Kafka Documentation. https://kafka.apache.org/documentation/
- Apache Spark Documentation — Structured Streaming Programming Guide.
  https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- Armbrust, M., Das, T., Sun, L., Yavuz, B., Zhu, S., Murthy, R., Torres, J.,
  van Hovell, H., Ionescu, A., & others. (2018). Structured Streaming: A
  Declarative API for Real-Time Applications in Apache Spark.
  *Proceedings of the 2018 International Conference on Management of Data
  (SIGMOD)*, 601–613.
- Armbrust, M., Ghodsi, A., Xin, R., & Zaharia, M. (2020). Lakehouse: A New
  Generation of Open Platforms that Unify Data Warehousing and Advanced
  Analytics. *Proceedings of the Conference on Innovative Data Systems
  Research (CIDR)*.
- dbt Documentation. https://docs.getdbt.com/
- Delta Lake Documentation. https://docs.delta.io/
- Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly
  Media.
- Kreps, J. (2014). Questioning the Lambda Architecture. O'Reilly Radar.
  https://www.oreilly.com/radar/questioning-the-lambda-architecture/
- Kreps, J., Narkhede, N., & Rao, J. (2011). Kafka: A Distributed Messaging
  System for Log Processing. *Proceedings of the NetDB Workshop*.
- Marz, N., & Warren, J. (2015). *Big Data: Principles and Best Practices
  of Scalable Realtime Data Systems*. Manning Publications.
