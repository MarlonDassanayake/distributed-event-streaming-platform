package io.streamplatform.benchmark;

/**
 * Entry point for the load harness.
 *
 * <pre>
 * throughput --bootstrap broker1:9092,... --rate 200000 [--find-max true]
 *            [--partitions 6 --rf 3 --producers 4 --consumers 3 --record-bytes 256]
 *            [--warmup 15 --duration 60] [--out BENCHMARKS.md]
 * failover   --bootstrap ... --rate 100000 --duration 90 [--out BENCHMARKS.md]
 *            (kill a broker mid-run; scripts/failover-bench.sh orchestrates this)
 * </pre>
 */
public final class BenchmarkMain {

    public static void main(String[] args) {
        if (args.length == 0) {
            System.err.println("Usage: throughput|failover [--option value ...]");
            System.exit(64);
        }
        BenchConfig config = BenchConfig.parse(args, 1);
        int exit = switch (args[0]) {
            case "throughput" -> ThroughputBench.run(config);
            case "failover" -> FailoverBench.run(config);
            default -> {
                System.err.println("Unknown mode: " + args[0]);
                yield 64;
            }
        };
        System.exit(exit);
    }

    private BenchmarkMain() {}
}
