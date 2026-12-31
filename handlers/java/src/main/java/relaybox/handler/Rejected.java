package relaybox.handler;

/** An outcome with its own status. The message is safe to log. */
final class Rejected extends RuntimeException {
    final int status;

    Rejected(int status, String reason, Throwable cause) {
        super(reason, cause);
        this.status = status;
    }
}
