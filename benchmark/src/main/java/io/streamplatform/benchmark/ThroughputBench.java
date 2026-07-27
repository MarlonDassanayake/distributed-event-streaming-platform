package io.streamplatform.benchmark;

import io.streamplatform.client.StreamAdmin;
import org.HdrHistogram.Histogram;

import java.util.ArrayList;
import java.util.List;

/**
 * Measures the cluster's <b>sustained</b> end-to-end throughput and latency:
 * a fixed target rate held for the full measurement window after a warm-up,
 * with the run only counted as sustained if the acked rate kept up with the
 * target, latency stayed bounded, and consumers fully drained afterwards
 * (i.e. no hidden queue growth). {@code --find-max true} first walks a rate
 * ladder to locate the highest sustainable rate, then confirms it with a full
 * measurement window.
 */
final class ThroughputBench {

    /** A step is sustainable if acked rate reaches this fraction of target... */
    private static final double SUSTAINED_FRACTION = 0.97;
    /** ...and consume p99 stays under this bound (ms). */
    private static final double MAX_P99_MS = 500.0;

    private ThroughputBench() {}

    static int run(BenchConfig config) {
        System.out.println("== Throughput benchmark ==");
        System.out.println(EnvInfo.describe());
        try (StreamAdmin admin = new StreamAdmin(config.bootstrap())) {
            admin.awaitClusterReady(120_000);
            admin.createTopic(config.topic(), config.partitions(), config.replicationFactor(), 30_000);
        }

        try (LoadRunner runner = new LoadRunner(config, false)) {
            runner.start();
            long chosenRate = config.targetRate();
            List<String> ladderLog = new ArrayList<>();

            if (config.findMax()) {
                System.out.println("-- rate ladder (each step: 5s warm, 15s measure) --");
                long rate = Math.max(10_000, config.targetRate() / 4);
                long lastGood = 0;
                while (true) {
                    runner.setTargetRate(rate);
                    LoadRunner.sleep(5000);
                    runner.beginMeasurement();
                    LoadRunner.sleep(15_000);
                    LoadRunner.WindowResult step = runner.endMeasurement(15);
                    double p99Ms = step.latency().getValueAtPercentile(99) / 1000.0;
                    boolean ok = step.ackedPerSec() >= SUSTAINED_FRACTION * rate && p99Ms <= MAX_P99_MS;
                    String line = String.format("rate %,d -> acked %,d/s, consumed %,d/s, p99 %.1f ms  [%s]",
                            rate, step.ackedPerSec(), step.consumedPerSec(), p99Ms, ok ? "sustainable" : "NOT sustainable");
                    System.out.println(line);
                    ladderLog.add(line);
                    if (!ok) break;
                    lastGood = rate;
                    rate = (long) (rate * 1.25);
                }
                if (lastGood == 0) {
                    System.err.println("Even the lowest ladder rate was not sustainable.");
                    return 2;
                }
                chosenRate = lastGood;
                System.out.printf("-- confirming %,d events/sec over the full window --%n", chosenRate);
            }

            runner.setTargetRate(chosenRate);
            LoadRunner.sleep(config.warmupSeconds() * 1000L);
            runner.beginMeasurement();
            LoadRunner.sleep(config.durationSeconds() * 1000L);
            LoadRunner.WindowResult result = runner.endMeasurement(config.durationSeconds());
            long drainMs = runner.stopProducingAndDrain(120);

            boolean sustained = result.ackedPerSec() >= SUSTAINED_FRACTION * chosenRate
                    && result.latency().getValueAtPercentile(99) / 1000.0 <= MAX_P99_MS;

            String report = Report.throughputReport(config, chosenRate, result, drainMs, sustained, ladderLog);
            System.out.println(report);
            if (config.outFile() != null) {
                Report.writeFile(config.outFile(), report, false);
                System.out.println("Report written to " + config.outFile());
            }
            return sustained ? 0 : 3;
        }
    }

    static double percentileMs(Histogram histogram, double percentile) {
        return histogram.getValueAtPercentile(percentile) / 1000.0;
    }
}
