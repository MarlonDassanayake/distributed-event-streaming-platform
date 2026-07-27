package io.streamplatform.broker.storage;

/** Wraps unrecoverable I/O failures in the log layer. */
public class StorageException extends RuntimeException {
    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }

    public StorageException(String message) {
        super(message);
    }
}
