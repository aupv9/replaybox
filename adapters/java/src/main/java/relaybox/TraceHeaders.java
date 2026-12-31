package relaybox;

import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import java.util.HashMap;
import java.util.Map;

final class TraceHeaders {
    /**
     * What the W3C asks everyone to pass on. A longer one could exceed the header limit and
     * fail the caller's transaction.
     */
    private static final int MAX_TRACESTATE = 512;

    private static final boolean AVAILABLE = isAvailable();

    private TraceHeaders() {}

    static Map<String, String> addTo(Map<String, String> given) {
        Map<String, String> headers = given == null ? new HashMap<>() : new HashMap<>(given);
        boolean explicit =
                headers.keySet().stream()
                        .anyMatch(
                                name ->
                                        "traceparent".equalsIgnoreCase(name)
                                                || "tracestate".equalsIgnoreCase(name));
        if (AVAILABLE && !explicit) {
            OpenTelemetry.inject(headers);
            if (headers.getOrDefault("tracestate", "").length() > MAX_TRACESTATE) {
                headers.remove("tracestate");
            }
        }
        return headers;
    }

    private static boolean isAvailable() {
        try {
            Class.forName(
                    "io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator",
                    false,
                    TraceHeaders.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    /** Only loaded when the optional dependency is there. */
    private static final class OpenTelemetry {
        static void inject(Map<String, String> headers) {
            W3CTraceContextPropagator.getInstance().inject(Context.current(), headers, Map::put);
        }
    }
}
