package io.streamplatform.protocol;

/**
 * Identifies each RPC in the wire protocol.
 *
 * <p>Client-facing APIs are used by producers/consumers; internal APIs are only
 * exchanged between brokers (replication, controller election, metadata push).
 */
public enum ApiKey {
    PRODUCE(0),
    FETCH(1),
    METADATA(2),
    CREATE_TOPIC(3),
    LIST_OFFSETS(4),
    JOIN_GROUP(5),
    HEARTBEAT(6),
    LEAVE_GROUP(7),
    OFFSET_COMMIT(8),
    OFFSET_FETCH(9),
    // Internal (inter-broker) APIs.
    VOTE(10),
    APPLY_METADATA(11),
    CLUSTER_STATE(12),
    REPLICA_STATE(13),
    BROKER_PING(14);

    private static final ApiKey[] BY_ID;

    static {
        int max = 0;
        for (ApiKey k : values()) max = Math.max(max, k.id);
        BY_ID = new ApiKey[max + 1];
        for (ApiKey k : values()) BY_ID[k.id] = k;
    }

    public final short id;

    ApiKey(int id) {
        this.id = (short) id;
    }

    public static ApiKey fromId(short id) {
        if (id < 0 || id >= BY_ID.length || BY_ID[id] == null) {
            throw new IllegalArgumentException("Unknown api key: " + id);
        }
        return BY_ID[id];
    }
}
