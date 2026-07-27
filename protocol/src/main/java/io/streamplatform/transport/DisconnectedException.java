package io.streamplatform.transport;

/** The underlying connection dropped before a response arrived. */
public class DisconnectedException extends RuntimeException {
    public DisconnectedException(String message, Throwable cause) {
        super(message, cause);
    }
}
