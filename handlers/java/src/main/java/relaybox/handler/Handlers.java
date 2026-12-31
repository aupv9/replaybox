package relaybox.handler;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;

/**
 * Applies each event once, even when it is delivered again.
 *
 * <p>The inbox row and the registered function share one transaction. Redelivery of a committed
 * event finds its inbox row and is acknowledged without calling the function. {@link HandlerServer}
 * serves this to the worker.
 */
public final class Handlers {
    static final String PATH = "/internal/outbox";
    static final String FALLBACK_PATH = PATH + "/fallback";

    /** Must not end the transaction of the connection. */
    @FunctionalInterface
    public interface Function {
        void apply(Event event, Connection connection) throws Exception;
    }

    @FunctionalInterface
    public interface TypedFunction<T> {
        void apply(T payload, Event event, Connection connection) throws Exception;
    }

    /** Reads JSON text, for example {@code json -> mapper.readValue(json, Order.class)}. */
    @FunctionalInterface
    public interface Decoder<T> {
        T decode(String json) throws Exception;
    }

    /** Runs the work in one transaction: commit before returning, roll back if it throws. */
    @FunctionalInterface
    public interface Transactions {
        void run(Work work) throws Exception;

        @FunctionalInterface
        interface Work {
            void run(Connection connection) throws Exception;
        }
    }

    private static final System.Logger LOG = System.getLogger("relaybox.handler");

    private final String consumer;
    private final Transactions transactions;
    private final Map<String, Function> functions = new ConcurrentHashMap<>();
    private final Map<String, Function> fallbacks = new ConcurrentHashMap<>();

    /** The consumer is part of the inbox key, so keep it across replicas and releases. */
    public Handlers(String consumer, DataSource dataSource) {
        this(consumer, work -> inTransaction(dataSource, work));
    }

    public Handlers(String consumer, Transactions transactions) {
        this.consumer = consumer;
        this.transactions = transactions;
    }

    public Handlers on(String type, Function function) {
        return register(functions, type, function);
    }

    public <T> Handlers on(String type, Decoder<T> decoder, TypedFunction<T> function) {
        return on(type, typed(decoder, function));
    }

    /**
     * The function to call before the worker gives up on an event. Needs {@code fallback = true} in
     * relaybox.policy. It is not called if the event was applied after all.
     */
    public Handlers fallback(String type, Function function) {
        return register(fallbacks, type, function);
    }

    public <T> Handlers fallback(String type, Decoder<T> decoder, TypedFunction<T> function) {
        return fallback(type, typed(decoder, function));
    }

    private Handlers register(Map<String, Function> to, String type, Function function) {
        if (to.putIfAbsent(type, function) != null) {
            throw new IllegalStateException(type + " already has a function");
        }
        return this;
    }

    /** A payload that cannot be decoded is rejected with status 400. */
    public static <T> Function typed(Decoder<T> decoder, TypedFunction<T> function) {
        return (event, connection) -> {
            T payload;
            try {
                payload = decoder.decode(event.payload());
            } catch (Exception error) {
                throw new Rejected(400, "invalid payload", error);
            }
            function.apply(payload, event, connection);
        };
    }

    /**
     * Handle one request and return the status for it.
     *
     * @param mayStart asked once, just before the function is called. If it says no, nothing happens
     *     and the status is 503.
     */
    int handle(
            String path, String body, String idempotencyKey, String failure, BooleanSupplier mayStart) {
        Event event = null;
        try {
            event = Envelope.parse(body, idempotencyKey, failure);
            apply(event, (path.equals(PATH) ? functions : fallbacks).get(event.type()), mayStart);
            return 204;
        } catch (Throwable error) {
            int status = error instanceof Rejected rejected ? rejected.status : 500;
            // The message or the stack trace may quote the payload.
            String reason =
                    error instanceof Rejected ? error.getMessage() : error.getClass().getName();
            String id = event == null ? "unknown" : event.id().toString();
            LOG.log(System.Logger.Level.WARNING, "event {0} failed with {1}: {2}", id, status, reason);
            LOG.log(System.Logger.Level.DEBUG, "event " + id, error);
            return status;
        }
    }

    private void apply(Event event, Function function, BooleanSupplier mayStart) throws Exception {
        boolean[] started = {false};
        try {
            transactions.run(
                    connection -> {
                        boolean isNew = insertIntoInbox(connection, event);
                        if (!mayStart.getAsBoolean()) {
                            throw new SQLException("too late");
                        }
                        started[0] = true;
                        if (!isNew) {
                            return;
                        }
                        if (function == null) {
                            String type = event.type().replaceAll("\\p{Cntrl}", "?");
                            throw new Rejected(501, "no function for type " + type, null);
                        }
                        function.apply(event, connection);
                        // Fails if the function ignored a database error. PostgreSQL would answer
                        // the commit with a rollback, but the driver does not report that.
                        try (Statement statement = connection.createStatement()) {
                            statement.execute("SELECT 1");
                        }
                    });
        } catch (PermanentException error) {
            throw new Rejected(422, "permanent error", error);
        } catch (Exception error) {
            if (started[0]) {
                throw error;
            }
            // Nothing depended on the event yet, so no other event would fare better. 503 pauses
            // the worker and is retried without limit.
            throw new Rejected(503, "no inbox: " + error.getClass().getName(), error);
        }
    }

    private boolean insertIntoInbox(Connection connection, Event event) throws SQLException {
        // A concurrent delivery of the same id waits here until the first one ends.
        try (PreparedStatement statement =
                connection.prepareStatement(
                        "INSERT INTO inbox (consumer, event_id) VALUES (?, ?) ON CONFLICT DO NOTHING")) {
            statement.setString(1, consumer);
            statement.setObject(2, event.id());
            return statement.executeUpdate() == 1;
        }
    }

    private static void inTransaction(DataSource dataSource, Transactions.Work work)
            throws Exception {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                work.run(connection);
                connection.commit();
            } catch (Throwable error) {
                try {
                    connection.rollback();
                } catch (SQLException suppressed) {
                    error.addSuppressed(suppressed);
                }
                throw error;
            }
        }
    }
}
