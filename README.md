# Streaming Fraud-Feature Pipeline: Exactly-Once, Event-Time, Replayable

Ahmed Khubaib — MS in Quantitative Risk Analysis and Management, Georgia State University (expected May 2027); BSc (Hons) Management Science, LUMS.

## Abstract
Fraud models fail in production less from weak algorithms than from broken features: duplicated deliveries double-count velocity, late events leak future information into training data, and a schema change silently corrupts a column. This project implements the data-engineering core that prevents those failures — an event-time streaming pipeline computing point-in-time-correct velocity features (trailing 1h/24h counts and sums, amount z-score) with exactly-once effect at the sink, watermark-based late-data handling, versioned schema contracts with a dead-letter queue, and replay equivalence: rebuilding from the raw log reproduces streaming state exactly.

## Contribution
- Exactly-once effect from at-least-once delivery: idempotency-key primary-key deduplication inside the same transaction as feature emission and watermark advance — a crashed micro-batch lands completely or not at all (tested by fault injection).
- Late-but-allowed arrivals refresh already-emitted trailing-window features, so streaming state equals a from-scratch replay; events beyond allowed lateness go to a DLQ with reason codes, never silently dropped.
- Schema evolution (v1/v2 payment events) normalized through a versioned contract; violations are quarantined, not coerced.
- Point-in-time correctness proven by test: an event's features use only events at or before its event time.

## Design
Append-only raw log + feature sink + DLQ + watermark state in SQLite (standard library, runs anywhere). The contracts — primary-key dedup, transactional batch commit, watermark table, DLQ — map directly onto Kafka plus a transactional lakehouse sink in production; the local engine is labeled a simulation of that topology, not a broker. An (account, event_time) index is load-bearing: without it the same workload ran at 355 events/s, with it 15,140 events/s.

## Results (verified run, `reproduce.py`, seed 42)
20,000 synthetic payment events across 500 accounts (mixed v1/v2 schemas), plus 1,000 injected duplicate deliveries and 200 contract violations:
| Check | Result |
|---|---|
| Accepted | 20,000 / 20,000 |
| Duplicates absorbed | 1,000 / 1,000 |
| Contract violations quarantined to DLQ | 200 / 200 |
| Replay equivalence (streaming == rebuilt) | exact |
| Throughput | 15,140 events/s (21,200 events in 1.4s) |

Synthetic data: amounts are lognormal draws, accounts and timestamps simulated. The claims are about pipeline semantics, not fraud-detection accuracy.

## Reproduction
```bash
pip install -r requirements.txt
python -m pytest tests -q   # 8 tests
python reproduce.py          # writes results/results.json
```

## Limitations
Single-node SQLite sink: no partitioning, compaction, or exactly-once across external systems (the transactional-outbox pattern would be the production extension). Feature refresh covers a 24h affected window; longer windows widen refresh cost linearly. Watermark is global, not per-partition. Throughput is a laptop-class local figure, not a cluster benchmark.

## References
- Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly.
- Akidau, T. et al. (2015). The Dataflow model. *PVLDB* 8(12).
- Kreps, J. (2014). Questioning the Lambda Architecture. O'Reilly Radar.
- Zaharia, M. et al. (2016). Apache Spark: a unified engine for big data processing. *CACM* 59(11).

## Citation
See `CITATION.cff`.

## License

Code: MIT — see `LICENSE`.
