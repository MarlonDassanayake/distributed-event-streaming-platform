package io.streamplatform.benchmark;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/** Best-effort description of the machine the benchmark ran on. */
final class EnvInfo {

    private EnvInfo() {}

    static String describe() {
        String os = System.getProperty("os.name") + " " + System.getProperty("os.version")
                + " (" + System.getProperty("os.arch") + ")";
        String jvm = System.getProperty("java.vm.name") + " " + System.getProperty("java.version");
        int cores = Runtime.getRuntime().availableProcessors();
        String cpu = cpuModel();
        String host = System.getenv().getOrDefault("BENCH_HOST_DESCRIPTION", "");
        StringBuilder sb = new StringBuilder();
        sb.append("OS: ").append(os).append("; JVM: ").append(jvm)
                .append("; visible cores: ").append(cores);
        if (!cpu.isBlank()) sb.append("; CPU: ").append(cpu);
        if (!host.isBlank()) sb.append("; host: ").append(host);
        return sb.toString();
    }

    private static String cpuModel() {
        try {
            Path cpuinfo = Path.of("/proc/cpuinfo");
            if (Files.exists(cpuinfo)) {
                return Files.readAllLines(cpuinfo).stream()
                        .filter(l -> l.startsWith("model name"))
                        .map(l -> l.substring(l.indexOf(':') + 1).trim())
                        .findFirst().orElse("");
            }
            Process process = new ProcessBuilder("sysctl", "-n", "machdep.cpu.brand_string")
                    .redirectErrorStream(true).start();
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line = reader.readLine();
                process.waitFor();
                return line == null ? "" : line.trim();
            }
        } catch (Exception e) {
            return "";
        }
    }
}
