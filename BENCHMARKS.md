# Benchmark report

Generated: Mon, 27 Jul 2026 23:11:42 GMT

## Configuration

- Environment: OS: Linux 6.17.8-orbstack-00308-g8f9c941121b1 (aarch64); JVM: OpenJDK 64-Bit Server VM 21.0.11; visible cores: 10; host: Apple M2 Pro, 10 cores, 16 GB RAM, macOS 26.5.2 (Docker in a VM)
- Cluster: 3 brokers (Docker Compose), topic `bench` with 6 partitions, replication factor 3, acks=quorum (leader + 1 follower of 3 must persist before ack)
- Load: 4 producers, 3 consumers (one group), 256-byte records, target 156,250 events/sec, warm-up 15 s, measured 60 s

## Sustained end-to-end throughput

**Sustained throughput: 156,245 events/sec** (acknowledged produce rate held for 60 s at target 156,250/s; consumers kept pace at 156,229 events/sec and fully drained 3343 ms after producers stopped — no unbounded queue growth).

## End-to-end latency (produce send() -> consumer delivery)

| percentile | latency |
|---|---|
| p50 | 5.30 ms |
| p90 | 12.93 ms |
| **p99** | **55.36 ms** |
| p99.9 | 127.10 ms |
| max | 199.17 ms |

Samples: 9,373,796 consumed records; send failures during measurement: 0.

Run verdict: **SUSTAINED** (acked rate >= 97% of target, p99 <= 500 ms, consumers drained).

### Rate ladder (find-max)

```
rate 100,000 -> acked 100,028/s, consumed 100,069/s, p99 42.5 ms  [sustainable]
rate 125,000 -> acked 125,023/s, consumed 125,026/s, p99 53.4 ms  [sustainable]
rate 156,250 -> acked 156,263/s, consumed 156,164/s, p99 48.5 ms  [sustainable]
rate 195,312 -> acked 195,366/s, consumed 215,071/s, p99 4085.8 ms  [NOT sustainable]
```

## Failover under load (broker killed mid-run)

Generated: Mon, 27 Jul 2026 23:14:57 GMT

- Environment: OS: Linux 6.17.8-orbstack-00308-g8f9c941121b1 (aarch64); JVM: OpenJDK 64-Bit Server VM 21.0.11; visible cores: 10; host: Apple M2 Pro, 10 cores, 16 GB RAM, macOS 26.5.2 (Docker in a VM)
- Cluster: 3 brokers (Docker Compose), topic `bench-failover` with 6 partitions, replication factor 3, acks=quorum (leader + 1 follower of 3 must persist before ack)
- Load: 4 producers, 3 consumers (one group), 256-byte records, target 100,000 events/sec, warm-up 15 s, measured 90 s

- Observed unavailability window (no acks): **5000 ms**
- Recovery to >=90% of target rate after failover: **5300 ms**
- Acknowledged records: 9,255,359; distinct records delivered: 9,255,359
- Acknowledged records missing after failover: **0** -> **ZERO ACKNOWLEDGED DATA LOSS: PASS**
- Duplicate deliveries (allowed under at-least-once): 47 (0.0005%)
- Average acked rate over the whole window (including outage): 88,069 events/sec
- Consumer drain after producers stopped: 3321 ms

## Benchmark machine

All numbers above were measured on: Apple M2 Pro, 10 cores, 16 GB RAM, macOS 26.5
(cluster + harness inside a Docker VM with 10 CPUs / 8 GB; JVM flags:
brokers `-Xms1g -Xmx1g -XX:+AlwaysPreTouch`, harness `-Xms2g -Xmx2g`, OpenJDK 21).
Reproduce with `make bench-max` and `make bench-failover` — both reset the
cluster to a clean state first. No other significant workloads were running.
