# Distributed event-streaming platform — build, run, test, benchmark.

.PHONY: build test up down reset logs bench bench-max bench-failover clean

## Build all modules (skip tests).
build:
	./mvnw -q -DskipTests package

## Full build: unit + integration + chaos tests (no Docker needed).
test:
	./mvnw verify

## Bring up the 3-broker cluster + Prometheus + Grafana.
## Grafana: http://localhost:3000  Prometheus: http://localhost:9090
up:
	docker compose up -d --build broker1 broker2 broker3 prometheus grafana

down:
	docker compose down

## Stop the cluster and wipe broker data (benchmarks start from a clean slate).
reset:
	docker compose down -v

logs:
	docker compose logs -f broker1 broker2 broker3

## Throughput benchmark at a fixed target rate.
## Override: make bench RATE=150000 DURATION=60
RATE ?= 100000
DURATION ?= 60
WARMUP ?= 15
export BENCH_HOST_DESCRIPTION := $(shell ./scripts/host-desc.sh)
bench: reset up
	docker compose run --build --rm bench throughput \
	  --bootstrap broker1:9092,broker2:9092,broker3:9092 \
	  --topic bench --partitions 6 --rf 3 \
	  --producers 4 --consumers 3 --record-bytes 256 \
	  --rate $(RATE) --warmup $(WARMUP) --duration $(DURATION) \
	  --out /out/BENCHMARKS.md

## Find the maximum sustainable rate (ladder), then confirm it for DURATION seconds.
bench-max: reset up
	docker compose run --build --rm bench throughput \
	  --bootstrap broker1:9092,broker2:9092,broker3:9092 \
	  --topic bench --partitions 6 --rf 3 \
	  --producers 4 --consumers 3 --record-bytes 256 \
	  --rate $(RATE) --find-max true --warmup $(WARMUP) --duration $(DURATION) \
	  --out /out/BENCHMARKS.md

## Failover under load: kills a broker mid-run, proves zero acked-data loss.
bench-failover: reset up
	RATE=$(RATE) BENCH_HOST_DESCRIPTION="$(BENCH_HOST_DESCRIPTION)" ./scripts/failover-bench.sh

clean:
	./mvnw -q clean
	docker compose down -v
