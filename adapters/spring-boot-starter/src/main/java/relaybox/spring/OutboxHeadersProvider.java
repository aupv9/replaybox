package relaybox.spring;

import java.util.Map;

/**
 * A bean that adds headers to every event, for example the current tenant. Headers given for an
 * event win over these.
 */
@FunctionalInterface
public interface OutboxHeadersProvider {
    Map<String, String> headers();
}
