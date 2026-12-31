package relaybox.spring;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * @param type instead of the one for the class of the payload, or null
 * @param deliverAt do not deliver before, or null. Later events of the key wait as well.
 */
public record OutboxOptions(String type, Map<String, String> headers, Instant deliverAt) {
    public static final OutboxOptions DEFAULT = new OutboxOptions(null, Map.of(), null);

    public OutboxOptions {
        headers = Map.copyOf(headers);
    }

    public OutboxOptions withType(String type) {
        return new OutboxOptions(type, headers, deliverAt);
    }

    public OutboxOptions withHeader(String name, String value) {
        Map<String, String> more = new HashMap<>(headers);
        more.put(name, value);
        return new OutboxOptions(type, more, deliverAt);
    }

    public OutboxOptions withDeliverAt(Instant deliverAt) {
        return new OutboxOptions(type, headers, deliverAt);
    }
}
