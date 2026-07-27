package io.streamplatform.transport;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Test-only network fault injection for in-process clusters. Chaos tests declare
 * blocked node pairs; the transport layer consults this before delivering
 * traffic, which simulates a network partition at the message level (requests
 * are silently dropped, so peers observe timeouts exactly as they would with a
 * real partition). In production nothing ever registers a rule, so every check
 * is a single concurrent-set lookup on an empty set.
 */
public final class FaultInjector {

    private static final Set<String> BLOCKED_PAIRS = ConcurrentHashMap.newKeySet();

    private FaultInjector() {}

    /** Blocks traffic in both directions between two node tags. */
    public static void partition(String nodeA, String nodeB) {
        BLOCKED_PAIRS.add(nodeA + "|" + nodeB);
        BLOCKED_PAIRS.add(nodeB + "|" + nodeA);
    }

    public static void heal(String nodeA, String nodeB) {
        BLOCKED_PAIRS.remove(nodeA + "|" + nodeB);
        BLOCKED_PAIRS.remove(nodeB + "|" + nodeA);
    }

    public static void healAll() {
        BLOCKED_PAIRS.clear();
    }

    public static boolean isBlocked(String from, String to) {
        return !BLOCKED_PAIRS.isEmpty() && BLOCKED_PAIRS.contains(from + "|" + to);
    }
}
