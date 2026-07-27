package io.streamplatform.benchmark;

import io.streamplatform.client.StreamAdmin;

import java.util.concurrent.atomic.AtomicLongArray;

/**
 * The failover-under-load scenario: sustained produce/consume load while an
 * external actor (scripts/failover-bench.sh) kills a broker mid-run. Every
 * record carries a (producer, sequence) identity; producers record which
 * sequences were <b>acknowledged</b>, consumers record which were
 * <b>delivered</b>, and at the end the harness proves the acked set is a
 * subset of the delivered set — zero acknowledged data loss — and reports the
 * unavailability window it observed (longest gap with no acks) plus the time
 * to recover to 90% of the target rate.
 */
final class FailoverBench {

    private FailoverBench() {}

    static int run(BenchConfig config) {
        System.out.println("== Failover-under-load benchmark ==");
        System.out.println(EnvInfo.describe());
        System.out.printf("Run: %d s at %,d events/sec target; kill a broker mid-run "
                + "(scripts/failover-bench.sh does this automatically)%n",
                config.durationSeconds(), config.targetRate());
        try (StreamAdmin admin = new StreamAdmin(config.bootstrap())) {
            admin.awaitClusterReady(120_000);
            admin.createTopic(config.topic(), config.partitions(), config.replicationFactor(), 30_000);
        }

        try (LoadRunner runner = new LoadRunner(config, true)) {
            runner.start();
            LoadRunner.sleep(config.warmupSeconds() * 1000L);
            runner.beginMeasurement();
            System.out.println(">> measurement window started");
            long measureStartMs = runner.elapsedMs();
            LoadRunner.sleep(config.durationSeconds() * 1000L);
            LoadRunner.WindowResult window = runner.endMeasurement(config.durationSeconds());
            long measureEndMs = runner.elapsedMs();

            long drainMs = runner.stopProducingAndDrain(180);
            LoadRunner.SequenceCheck check = runner.verifySequences();
            Outage outage = findOutage(runner.ackedTimeline(), measureStartMs, measureEndMs,
                    config.targetRate());

            String report = Report.failoverReport(config, window, outage.downtimeMs,
                    outage.recoveryMs, drainMs, check);
            System.out.println(report);
            if (config.outFile() != null) {
                Report.writeFile(config.outFile(), report, true);
                System.out.println("Report appended to " + config.outFile());
            }
            return check.zeroLoss() ? 0 : 4;
        }
    }

    private record Outage(long downtimeMs, long recoveryMs) {}

    /**
     * Scans the acked-per-100ms timeline inside the measurement window for the
     * longest run of empty buckets (the unavailability window), then measures
     * how long after it ended the 1-second moving rate took to reach 90% of
     * target.
     */
    private static Outage findOutage(AtomicLongArray timeline, long startMs, long endMs, long targetRate) {
        int start = (int) (startMs / LoadRunner.TIMELINE_BUCKET_MS);
        int end = Math.min((int) (endMs / LoadRunner.TIMELINE_BUCKET_MS), timeline.length());
        int bestRunStart = -1;
        int bestRunLen = 0;
        int runStart = -1;
        for (int i = start; i < end; i++) {
            if (timeline.get(i) == 0) {
                if (runStart < 0) runStart = i;
                int len = i - runStart + 1;
                if (len > bestRunLen) {
                    bestRunLen = len;
                    bestRunStart = runStart;
                }
            } else {
                runStart = -1;
            }
        }
        if (bestRunLen == 0) {
            return new Outage(0, 0);
        }
        long downtimeMs = bestRunLen * LoadRunner.TIMELINE_BUCKET_MS;
        // Recovery: first 1s window at >= 90% of target after the outage ends.
        int outageEnd = bestRunStart + bestRunLen;
        long neededPerSecond = (long) (targetRate * 0.9);
        long recoveryMs = -1;
        for (int i = outageEnd; i + 10 <= end; i++) {
            long sum = 0;
            for (int j = i; j < i + 10; j++) sum += timeline.get(j);
            if (sum >= neededPerSecond) {
                recoveryMs = (i - outageEnd) * LoadRunner.TIMELINE_BUCKET_MS;
                break;
            }
        }
        return new Outage(downtimeMs, recoveryMs);
    }
}
