package io.streamplatform.broker.storage;

/** An incoming batch failed CRC validation. */
public class CorruptBatchException extends RuntimeException {
    public CorruptBatchException(String message) {
        super(message);
    }
}
