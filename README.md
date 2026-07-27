# Distributed Event-Streaming Platform

[![CI](https://github.com/marlondassanayake/distributed-event-streaming-platform/actions/workflows/ci.yml/badge.svg)](../../actions)

A distributed event-streaming platform in the style of Apache Kafka, written
from scratch in Java 21: persistent partitioned append-only commit
logs, leader–follower replication with automatic failover, offset-based
consumer groups with rebalancing, and asynchronous Netty networking with write
batching and backpressure. The fault-injection test suite kills brokers and
partitions the network under load and checks the core invariant every time:
**no acknowledged record is ever lost**.

I built this to understand how Kafka actually works by having to make the same
design decisions myself. It is not a production system — see
[known simplifications](#known-simplifications).

## Measured performance

All numbers come from the repo's own benchmark harness (`make bench-max`);
[BENCHMARKS.md](BENCHMARKS.md) has the full report and reproduction steps.

| Metric | Result |
|---|---|
| Sustained end-to-end throughput | **156,245 events/sec** (60 s window; 195k/s was rejected as not sustainable) |
| End-to-end latency (produce → consume) | p50 **5.3 ms** · p90 **12.9 ms** · **p99 55.4 ms** · p99.9 127.1 ms |
| Failover under load (`docker kill` a broker at 100k events/sec) | **5.0 s** unavailability, back to ≥90% of target rate ~5 s after acks resumed, **zero acknowledged-data loss** (9,255,359 acked records, all delivered; 47 duplicates under at-least-once) |

Setup: 3-broker Docker Compose cluster on an Apple M2 Pro (10 cores, 16 GB),
topic with 6 partitions, replication factor 3, quorum acks (leader + 1
follower must persist each batch before it is acknowledged), 256-byte records,
4 producers / 3 consumers in one group. The harness holds a fixed target rate,
verifies consumers keep pace and fully drain (no hidden queue growth), and
only reports a rate as *sustained* if the acked rate stayed within 3% of
target with bounded latency.

## Quick start

```bash
make up              # 3 brokers + Prometheus + Grafana (one command)
make bench           # throughput benchmark at RATE (default 100k/s) -> BENCHMARKS.md
make bench-max       # find the maximum sustainable rate, then confirm it
make bench-failover  # kill a broker mid-load; prove zero acked-data loss
make test            # unit + integration + chaos tests (no Docker required)
```

| Endpoint | Where |
|---|---|
| Brokers (host) | `localhost:19092–19094` |
| Grafana dashboard | <http://localhost:3000> (anonymous admin) |
| Prometheus | <http://localhost:9090> |
| Broker metrics | `localhost:9394–9396/metrics` |

## Architecture

```mermaid
flowchart LR
    subgraph clients [Clients]
        P[Producer<br/>batching + backpressure]
        C[Consumer group<br/>offsets + rebalancing]
    end
    subgraph cluster [3-broker cluster]
        B1["Broker 1 (controller)<br/>segmented commit log"]
        B2[Broker 2<br/>segmented commit log]
        B3[Broker 3<br/>segmented commit log]
    end
    P -- "PRODUCE (acks=quorum)" --> B1
    C -- "FETCH ≤ high watermark" --> B1
    B2 -- "replica FETCH (pull)" --> B1
    B3 -- "replica FETCH (pull)" --> B1
    B1 <-. "heartbeats / votes /<br/>metadata push" .-> B2
    B1 <-. " " .-> B3
    B2 <-. " " .-> B3
    PR[Prometheus] --> B1 & B2 & B3
    G[Grafana] --> PR
```

Modules: [`protocol`](protocol/) (wire format + async transport) ·
[`broker`](broker/) (storage, replication, controller, groups) ·
[`client`](client/) (producer/consumer/admin) ·
[`benchmark`](benchmark/) (load harness) ·
[`integration-tests`](integration-tests/) (in-process cluster + chaos suites).

### Storage: partitioned append-only commit log

Each partition is a directory of **segment files** plus a **sparse offset
index** (an 8-byte entry every ~4 KiB of log). Records travel and rest in the
same batch format: a CRC-32C-protected batch whose `baseOffset` and
`leaderEpoch` header fields sit *outside* the checksum so the leader can assign
them without re-hashing the payload. On restart a broker re-validates the last
segment batch-by-batch and truncates any torn write; offsets are stable across
restarts, and consumers can replay from any offset. Durability of acknowledged
data comes from **quorum replication**, not per-write fsync (the same trade
Kafka makes by default); segments are flushed on a short interval and on roll.

### Replication: leader–follower with quorum high watermark

Followers **pull** batches from partition leaders (long-polled fetches, so
replication is quiet at idle and batches under load). The leader learns each
follower's log-end offset from the offsets they fetch at and advances the
**high watermark** to the offset that a *majority of the replica set* has
persisted. A produce with `acks=quorum` is acknowledged only once the high
watermark passes its batch — so with RF=3, every acked record is on ≥2 brokers
— and consumers only ever read up to the high watermark, so they never see
records that could be rolled back.

Every leadership change bumps a per-partition **leader epoch**, stamped into
each batch and checkpointed alongside the log. After a failover, a follower
whose log diverges (it has an unacknowledged suffix from a deposed leader)
detects this via a Kafka-style epoch check on fetch and truncates to the point
of divergence before resuming.

### Control plane: elected controller, lease-fenced leaders

One broker acts as **controller**, elected by majority vote over monotonically
increasing, **persisted** epochs — a broker durably grants each epoch at most
once, so two controllers can never share an epoch, and any stale controller is
fenced by epoch checks on every message it sends. The controller heartbeats
all brokers, detects failures, and on a broker death promotes the most
caught-up live replica for each of its partitions — but **only when a majority
of the replica set reports its log state** (any two majorities intersect, so
the winner provably holds every quorum-acked record). If a majority is
unreachable, the partition goes offline rather than risk electing a stale
leader (consistency over availability; there is no unclean election).

Two more rules close the classic split-brain windows:

- a controller that cannot reach a majority of the cluster **resigns**;
- partition leaders hold a **lease**: they refuse to acknowledge quorum
  produces once they haven't heard from a controller within the lease window,
  and the controller waits out two lease windows before re-electing — so a
  leader that gets partitioned away has fenced itself before its replacement
  can acknowledge anything.

This is deliberately simpler than Raft/KRaft (there is no replicated metadata
log; metadata is pushed as fenced, versioned snapshots) and the chaos suite
validates it against the failure modes it is designed for: single-broker
crashes, controller crashes, and network partitions.

### Delivery guarantee: at-least-once

An acknowledged record is never lost (quorum-persisted, and failover only
promotes replicas that provably hold it). The producer retries on retriable
errors and timeouts until its delivery timeout, refreshing metadata to find
new leaders — a retry after a lost ack can duplicate a record, so delivery is
**at-least-once** (there is no idempotent producer or transactions). Consumers
commit offsets *after* processing; on rebalance or crash they resume from the
last commit, re-processing at most the uncommitted tail. The failover
benchmark measures the duplicate rate alongside the zero-loss check.

### Consumer groups: coordinator-driven rebalancing

Committed offsets are records in an internal replicated topic (`__offsets`);
the **group coordinator** for a group is the current leader of the offsets
partition the group hashes to, so coordination fails over with partition
leadership, and offset commits are quorum-acked like any other write. On
leadership change the new coordinator rebuilds the offset table by replaying
the partition. Rebalancing is server-side: joins park until every member has
rejoined (stragglers are dropped at the rebalance timeout), then each member
receives its **range assignment** and a bumped generation; stale-generation
commits are rejected, and members discover rebalances via heartbeat responses.

### Networking: async Netty, batching, backpressure

One binary protocol (length-framed, correlation ids) serves clients and
inter-broker traffic on a single port. Requests are decoded on Netty event
loops and handled on striped executors keyed by connection — per-connection
ordering without a global lock. Long-poll fetches park in a purgatory instead
of blocking threads and complete when the high watermark or log end advances.
Backpressure exists at every hop: the producer's buffer is bounded
(`send()` blocks when the cluster falls behind), in-flight requests per broker
are capped, and the broker stops reading from connections whose write buffers
back up, letting TCP flow control push back rather than buffering unboundedly.

### Observability

Every broker exports Prometheus metrics: throughput (records/bytes in/out),
request-latency histograms per API, partition leadership and
under-replication, controller state and elections, consumer lag per
group/partition, purgatory depths, and connection counts. `make up` provisions
Grafana with a [ready-made dashboard](deploy/grafana/dashboards/streaming-cluster-overview.json).

## Testing

- **Unit tests** (`protocol`, `broker`): batch format and CRC behaviour, serde
  round-trips, segment append/read, index lookup, crash recovery with torn
  writes, epoch bookkeeping and truncation, range assignment.
- **Integration tests** (in-process 3-broker cluster, real sockets):
  produce→replicate→consume with quorum acks, replay from arbitrary offsets,
  committed-offset resume, join/leave rebalancing.
- **Chaos tests** (fault injection, also in-process — they run in CI):
  - kill a partition leader under load (`SIGKILL`-style: no flush, no
    goodbyes) → failover, and every acked record is still consumable;
  - **network-partition** a leader away from its peers while clients can still
    reach it → its lease expires, it stops acking, a new leader takes over,
    the deposed leader rejoins and truncates — zero acked loss;
  - kill the controller → new controller elected, cluster keeps serving;
  - restart a crashed broker → log recovery, divergence truncation, catch-up,
    then survive killing the *new* leader.
- **Docker-level failover benchmark** (`make bench-failover`): `docker kill`s
  a real broker mid-load and the harness proves the acked set is a subset of
  the delivered set while measuring the unavailability window.

## Reproducing the benchmark

```bash
make up
make bench-max            # rate ladder -> confirm max sustainable rate (writes BENCHMARKS.md)
make bench-failover       # failover under load (appends to BENCHMARKS.md)
```

The harness generates the load (configurable producers/consumers/record
size/target rate), stamps each record with a monotonic send timestamp
(producers and consumers share one JVM, so latency needs no clock sync), and
reports the full HdrHistogram latency distribution. A run only counts as
**sustained** if the acked rate stays ≥97% of target, p99 stays bounded, and
consumers fully drain after producers stop. Numbers vary with hardware; run it
on your own machine and read the environment block in the report.

## Known simplifications

Things real Kafka has that this platform doesn't:

- static cluster membership (no broker discovery or partition reassignment);
- no log retention/compaction, no transactions, no idempotent producer
  (hence at-least-once, not exactly-once);
- metadata via fenced snapshots from an elected controller, not a replicated
  Raft log — safe for the tested failure modes, weaker than KRaft in general;
- no TLS/auth, no quotas; single listener; no preferred-leader rebalancing.

## License

[MIT](LICENSE)
