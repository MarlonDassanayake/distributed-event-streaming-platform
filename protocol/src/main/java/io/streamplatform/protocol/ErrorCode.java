package io.streamplatform.protocol;

/** Protocol-level error codes carried in responses. */
public enum ErrorCode {
    NONE(0),
    UNKNOWN(1),
    UNKNOWN_TOPIC_OR_PARTITION(2),
    NOT_LEADER(3),
    LEADER_NOT_AVAILABLE(4),
    OFFSET_OUT_OF_RANGE(5),
    NOT_ENOUGH_REPLICAS(6),
    REQUEST_TIMED_OUT(7),
    /** Follower log diverges from the leader; response carries the truncation point. */
    DIVERGING_EPOCH(8),
    /** Request carried a stale leader epoch or controller epoch and was fenced. */
    FENCED_EPOCH(9),
    NOT_CONTROLLER(10),
    NOT_COORDINATOR(11),
    REBALANCE_IN_PROGRESS(12),
    UNKNOWN_MEMBER(13),
    ILLEGAL_GENERATION(14),
    TOPIC_ALREADY_EXISTS(15),
    INVALID_REQUEST(16),
    CORRUPT_RECORD(17),
    BROKER_NOT_AVAILABLE(18);

    private static final ErrorCode[] BY_ID;

    static {
        int max = 0;
        for (ErrorCode e : values()) max = Math.max(max, e.id);
        BY_ID = new ErrorCode[max + 1];
        for (ErrorCode e : values()) BY_ID[e.id] = e;
    }

    public final short id;

    ErrorCode(int id) {
        this.id = (short) id;
    }

    public static ErrorCode fromId(short id) {
        if (id < 0 || id >= BY_ID.length || BY_ID[id] == null) return UNKNOWN;
        return BY_ID[id];
    }

    /** Errors that a client may safely retry (possibly after a metadata refresh). */
    public boolean retriable() {
        return this == NOT_LEADER || this == LEADER_NOT_AVAILABLE || this == NOT_ENOUGH_REPLICAS
                || this == REQUEST_TIMED_OUT || this == NOT_COORDINATOR || this == REBALANCE_IN_PROGRESS
                || this == BROKER_NOT_AVAILABLE || this == UNKNOWN_TOPIC_OR_PARTITION;
    }
}
