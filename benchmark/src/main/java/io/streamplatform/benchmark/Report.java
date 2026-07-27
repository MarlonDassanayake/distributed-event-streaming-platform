package io.streamplatform.benchmark;

import org.HdrHistogram.Histogram;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;

/** Renders benchmark results as the markdown that becomes BENCHMARKS.md. */
final class Report {

    private Report() {}

    static String throughputReport(BenchConfig config, long targetRate, LoadRunner.WindowResult result,
                                   long drainMs, boolean sustained, List<String> ladderLog) {
        Histogram latency = result.latency();
        StringBuilder sb = new StringBuilder();
        sb.append("# Benchmark report\n\n");
        sb.append("Generated: ").append(now()).append("\n\n");
        sb.append("## Configuration\n\n");
        appendConfig(sb, config, targetRate);
        sb.append("\n## Sustained end-to-end throughput\n\n");
        sb.append(String.format(
                "**Sustained throughput: %,d events/sec** (acknowledged produce rate held for %d s"
                        + " at target %,d/s; consumers kept pace at %,d events/sec and fully drained"
                        + " %d ms after producers stopped — no unbounded queue growth).%n%n",
                result.ackedPerSec(), config.durationSeconds(), targetRate,
                result.consumedPerSec(), drainMs));
        sb.append("## End-to-end latency (produce send() -> consumer delivery)\n\n");
        sb.append("| percentile | latency |\n|---|---|\n");
        sb.append(String.format("| p50 | %.2f ms |%n", latency.getValueAtPercentile(50) / 1000.0));
        sb.append(String.format("| p90 | %.2f ms |%n", latency.getValueAtPercentile(90) / 1000.0));
        sb.append(String.format("| **p99** | **%.2f ms** |%n", latency.getValueAtPercentile(99) / 1000.0));
        sb.append(String.format("| p99.9 | %.2f ms |%n", latency.getValueAtPercentile(99.9) / 1000.0));
        sb.append(String.format("| max | %.2f ms |%n", latency.getMaxValue() / 1000.0));
        sb.append("Samples: ").append(String.format("%,d", latency.getTotalCount()))
                .append(" consumed records; send failures during measurement: ")
                .append(result.sendFailures()).append(".\n\n");
        sb.append("Run verdict: ").append(sustained
                ? "**SUSTAINED** (acked rate >= 97% of target, p99 <= 500 ms, consumers drained)"
                : "**NOT SUSTAINED** — rerun at a lower rate; do not quote these numbers").append(".\n");
        if (!ladderLog.isEmpty()) {
            sb.append("\n### Rate ladder (find-max)\n\n```\n");
            ladderLog.forEach(line -> sb.append(line).append('\n'));
            sb.append("```\n");
        }
        return sb.toString();
    }

    static String failoverReport(BenchConfig config, LoadRunner.WindowResult window, long downtimeMs,
                                 long recoveryMs, long drainMs, LoadRunner.SequenceCheck check) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n## Failover under load (broker killed mid-run)\n\n");
        sb.append("Generated: ").append(now()).append("\n\n");
        appendConfig(sb, config, config.targetRate());
        sb.append('\n');
        sb.append(String.format("- Observed unavailability window (no acks): **%d ms**%n", downtimeMs));
        sb.append(recoveryMs >= 0
                ? String.format("- Recovery to >=90%% of target rate after failover: **%d ms**%n", recoveryMs)
                : "- Recovery to >=90% of target rate: not reached within the window\n");
        sb.append(String.format("- Acknowledged records: %,d; distinct records delivered: %,d%n",
                check.acked(), check.consumedDistinct()));
        sb.append(String.format("- Acknowledged records missing after failover: **%d** -> %s%n",
                check.missing(), check.zeroLoss() ? "**ZERO ACKNOWLEDGED DATA LOSS: PASS**" : "**FAIL**"));
        sb.append(String.format("- Duplicate deliveries (allowed under at-least-once): %,d (%.4f%%)%n",
                check.duplicates(), 100.0 * check.duplicates() / Math.max(1, check.consumedDistinct())));
        sb.append(String.format("- Average acked rate over the whole window (including outage): %,d events/sec%n",
                window.ackedPerSec()));
        sb.append(String.format("- Consumer drain after producers stopped: %d ms%n", drainMs));
        return sb.toString();
    }

    private static void appendConfig(StringBuilder sb, BenchConfig config, long targetRate) {
        sb.append("- Environment: ").append(EnvInfo.describe()).append('\n');
        sb.append("- Cluster: 3 brokers (Docker Compose), topic `").append(config.topic())
                .append("` with ").append(config.partitions()).append(" partitions, replication factor ")
                .append(config.replicationFactor())
                .append(", acks=quorum (leader + 1 follower of 3 must persist before ack)\n");
        sb.append("- Load: ").append(config.producers()).append(" producers, ")
                .append(config.consumers()).append(" consumers (one group), ")
                .append(config.recordBytes()).append("-byte records, target ")
                .append(String.format("%,d", targetRate)).append(" events/sec, warm-up ")
                .append(config.warmupSeconds()).append(" s, measured ")
                .append(config.durationSeconds()).append(" s\n");
        if (!config.reportLabel().isBlank()) {
            sb.append("- Label: ").append(config.reportLabel()).append('\n');
        }
    }

    private static String now() {
        return ZonedDateTime.now().format(DateTimeFormatter.RFC_1123_DATE_TIME);
    }

    static void writeFile(String path, String content, boolean append) {
        try {
            Path p = Path.of(path);
            if (p.getParent() != null) Files.createDirectories(p.getParent());
            if (append && Files.exists(p)) {
                Files.writeString(p, content, StandardCharsets.UTF_8, StandardOpenOption.APPEND);
            } else {
                Files.writeString(p, content, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write report " + path, e);
        }
    }
}
