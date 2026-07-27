package io.streamplatform.benchmark;

import java.util.HashMap;
import java.util.Map;

/** Command-line configuration for the load harness. */
record BenchConfig(
        String bootstrap,
        String topic,
        int partitions,
        int replicationFactor,
        int producers,
        int consumers,
        int recordBytes,
        long targetRate,
        int warmupSeconds,
        int durationSeconds,
        boolean findMax,
        String outFile,
        String reportLabel) {

    static BenchConfig parse(String[] args, int firstArg) {
        Map<String, String> opts = new HashMap<>();
        for (int i = firstArg; i < args.length; i += 2) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) {
                throw new IllegalArgumentException("Malformed option: " + args[i]);
            }
            opts.put(args[i].substring(2), args[i + 1]);
        }
        return new BenchConfig(
                opts.getOrDefault("bootstrap", "127.0.0.1:9092"),
                opts.getOrDefault("topic", "bench"),
                Integer.parseInt(opts.getOrDefault("partitions", "6")),
                Integer.parseInt(opts.getOrDefault("rf", "3")),
                Integer.parseInt(opts.getOrDefault("producers", "4")),
                Integer.parseInt(opts.getOrDefault("consumers", "3")),
                Integer.parseInt(opts.getOrDefault("record-bytes", "256")),
                Long.parseLong(opts.getOrDefault("rate", "100000")),
                Integer.parseInt(opts.getOrDefault("warmup", "15")),
                Integer.parseInt(opts.getOrDefault("duration", "60")),
                Boolean.parseBoolean(opts.getOrDefault("find-max", "false")),
                opts.get("out"),
                opts.getOrDefault("label", ""));
    }
}
