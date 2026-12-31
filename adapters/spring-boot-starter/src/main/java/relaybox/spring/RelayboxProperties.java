package relaybox.spring;

import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("relaybox")
public class RelayboxProperties {
    /**
     * Name of this application in the inbox, the same across replicas and releases. Defaults to
     * spring.application.name.
     */
    private String consumer;

    /** Port on 127.0.0.1 for the worker, HANDLER_PORT there. 0 picks a free one, for tests. */
    private int handlerPort = 8090;

    /** Event types and their payload classes, instead of an OutboxEvent annotation on the class. */
    private Map<String, Class<?>> types = new HashMap<>();

    public String getConsumer() {
        return consumer;
    }

    public void setConsumer(String consumer) {
        this.consumer = consumer;
    }

    public int getHandlerPort() {
        return handlerPort;
    }

    public void setHandlerPort(int handlerPort) {
        this.handlerPort = handlerPort;
    }

    public Map<String, Class<?>> getTypes() {
        return types;
    }

    public void setTypes(Map<String, Class<?>> types) {
        this.types = types;
    }
}
