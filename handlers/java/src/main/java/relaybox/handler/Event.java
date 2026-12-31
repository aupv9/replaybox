package relaybox.handler;

import java.util.Map;
import java.util.UUID;

/**
 * @param payload JSON text
 * @param failure why the event is about to be given up, only set for a fallback
 */
public record Event(
        UUID id,
        String key,
        String type,
        long sequence,
        Map<String, String> headers,
        String payload,
        String failure) {}
