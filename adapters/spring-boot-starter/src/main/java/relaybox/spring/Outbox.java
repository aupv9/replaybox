package relaybox.spring;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.Assert;
import tools.jackson.databind.json.JsonMapper;

/** Writes events in the current Spring transaction, so they exist if and only if it commits. */
public class Outbox {
    private final DataSource dataSource;
    private final JdbcTemplate jdbc;
    private final JsonMapper json;
    private final EventTypes types;
    private final ObjectProvider<OutboxHeadersProvider> providers;

    Outbox(
            DataSource dataSource,
            JsonMapper json,
            EventTypes types,
            ObjectProvider<OutboxHeadersProvider> providers) {
        this.dataSource = dataSource;
        this.jdbc = new JdbcTemplate(dataSource);
        this.json = json;
        this.types = types;
        this.providers = providers;
    }

    /**
     * Events with the same key are delivered in the order in which they were written.
     *
     * @return the id of the event, or of the first one if the type goes to several destinations
     * @throws IllegalStateException without a transaction on the database of the outbox
     */
    public UUID schedule(Object payload, String key) {
        return schedule(payload, key, OutboxOptions.DEFAULT);
    }

    public UUID schedule(Object payload, String key, OutboxOptions options) {
        Assert.hasText(key, "an event needs a key");
        requireTransaction(dataSource);
        return jdbc.queryForObject(
                "SELECT relaybox.enqueue(?, ?, ?::text::jsonb, ?::text::jsonb, ?::timestamptz)",
                UUID.class,
                key,
                type(payload, options),
                json.writeValueAsString(payload),
                headers(options),
                options.deliverAt() == null ? null : options.deliverAt().atOffset(ZoneOffset.UTC));
    }

    /** Faster than one call for each, and safe from deadlocks between keys. */
    public <T> List<UUID> scheduleMany(Collection<T> payloads, Function<? super T, String> key) {
        return scheduleMany(payloads, key, OutboxOptions.DEFAULT);
    }

    /** The options apply to every event. They cannot have a time of delivery. */
    public <T> List<UUID> scheduleMany(
            Collection<T> payloads, Function<? super T, String> key, OutboxOptions options) {
        Assert.isNull(options.deliverAt(), "scheduleMany does not support deliverAt");
        String[] keys = payloads.stream().map(key).toArray(String[]::new);
        for (String each : keys) {
            Assert.hasText(each, "an event needs a key");
        }
        requireTransaction(dataSource);
        return jdbc.queryForObject(
                "SELECT relaybox.enqueue_many(?, ?, ?::jsonb[], ?::text::jsonb)",
                (row, number) -> List.of((UUID[]) row.getArray(1).getArray()),
                keys,
                payloads.stream().map(payload -> type(payload, options)).toArray(String[]::new),
                payloads.stream().map(json::writeValueAsString).toArray(String[]::new),
                headers(options));
    }

    private String type(Object payload, OutboxOptions options) {
        return options.type() != null ? options.type() : types.of(payload.getClass());
    }

    private String headers(OutboxOptions options) {
        Map<String, String> headers = new HashMap<>();
        providers.orderedStream().forEach(provider -> headers.putAll(provider.headers()));
        headers.putAll(options.headers());
        return json.writeValueAsString(headers);
    }

    /**
     * The active transaction may belong to a message broker or another database. A connection of
     * this one would then commit on its own.
     */
    static Connection requireTransaction(DataSource dataSource) {
        if (TransactionSynchronizationManager.isActualTransactionActive()
                && TransactionSynchronizationManager.getResource(dataSource)
                        instanceof ConnectionHolder holder) {
            if (EndedTransactions.contains(holder)) {
                throw new IllegalStateException(
                        "the transaction has ended, write the event before or in a new transaction");
            }
            Connection connection = holder.getConnection();
            try {
                if (!connection.getAutoCommit()) {
                    return connection;
                }
            } catch (SQLException error) {
                throw new IllegalStateException("the connection of the transaction is broken", error);
            }
        }
        throw new IllegalStateException(
                "the outbox needs an active transaction on its database, is @Transactional missing?");
    }
}
