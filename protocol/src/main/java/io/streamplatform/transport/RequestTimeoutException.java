package io.streamplatform.transport;

/** No response arrived within the request timeout. */
public class RequestTimeoutException extends RuntimeException {
    public RequestTimeoutException(String message) {
        super(message);
    }
}
