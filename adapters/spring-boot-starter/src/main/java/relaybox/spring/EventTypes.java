package relaybox.spring;

import java.util.HashMap;
import java.util.Map;
import org.springframework.core.annotation.AnnotatedElementUtils;

/** The names under which event classes leave the application. */
class EventTypes {
    private final Map<Class<?>, String> configured = new HashMap<>();

    EventTypes(Map<String, Class<?>> types) {
        types.forEach(
                (type, payload) -> {
                    if (configured.putIfAbsent(payload, type) != null) {
                        throw new IllegalStateException(
                                "relaybox.types has two names for " + payload.getName());
                    }
                });
    }

    /** Never falls back to the class name: consumers would come to depend on it. */
    String of(Class<?> payload) {
        String type = configured.get(payload);
        if (type != null) {
            return type;
        }
        OutboxEvent annotation =
                AnnotatedElementUtils.findMergedAnnotation(payload, OutboxEvent.class);
        if (annotation == null || annotation.value().isBlank()) {
            throw new IllegalArgumentException(
                    payload.getName()
                            + " has no event type, add @OutboxEvent or an entry in relaybox.types");
        }
        return annotation.value();
    }
}
