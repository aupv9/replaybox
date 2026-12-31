package relaybox;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

/** Writes events to the outbox in the transaction of the caller's connection. */
public final class Relaybox {
    private Relaybox() {}

    /** One element of {@link #enqueueMany}. */
    public record Event(String key, String kind, String json) {}

    public static UUID enqueue(Connection connection, String key, String kind, String json)
            throws SQLException {
        return enqueue(connection, key, kind, json, null, null);
    }

    /**
     * The current OpenTelemetry trace context is added unless {@code headers} has
     * {@code traceparent} or {@code tracestate}.
     *
     * @param headers plain names and printable ASCII values, or null
     * @param deliverAt not delivered before this time, and neither are later events of the
     *     same key; null for at once
     */
    public static UUID enqueue(
            Connection connection,
            String key,
            String kind,
            String json,
            Map<String, String> headers,
            Instant deliverAt)
            throws SQLException {
        requireTransaction(connection);
        Map<String, String> all = TraceHeaders.addTo(headers);
        try (PreparedStatement statement =
                connection.prepareStatement(
                        "SELECT relaybox.enqueue(?, ?, ?::text::jsonb, jsonb_object(?, ?), ?::timestamptz)")) {
            statement.setString(1, key);
            statement.setString(2, kind);
            statement.setString(3, json);
            statement.setArray(4, text(connection, all.keySet()));
            statement.setArray(5, text(connection, all.values()));
            statement.setObject(
                    6,
                    deliverAt == null ? null : deliverAt.atOffset(ZoneOffset.UTC),
                    Types.TIMESTAMP_WITH_TIMEZONE);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getObject(1, UUID.class);
            }
        }
    }

    /**
     * Writes events in this order, all with the same headers, and returns their ids.
     *
     * @param headers as for {@link #enqueue(Connection, String, String, String, Map, Instant)}
     */
    public static List<UUID> enqueueMany(
            Connection connection, List<Event> events, Map<String, String> headers)
            throws SQLException {
        requireTransaction(connection);
        Map<String, String> all = TraceHeaders.addTo(headers);
        try (PreparedStatement statement =
                connection.prepareStatement(
                        "SELECT relaybox.enqueue_many(?, ?, ?::text[]::jsonb[], jsonb_object(?, ?))")) {
            statement.setArray(1, column(connection, events, Event::key));
            statement.setArray(2, column(connection, events, Event::kind));
            statement.setArray(3, column(connection, events, Event::json));
            statement.setArray(4, text(connection, all.keySet()));
            statement.setArray(5, text(connection, all.values()));
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return List.of((UUID[]) result.getArray(1).getArray());
            }
        }
    }

    private static void requireTransaction(Connection connection) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalStateException("relaybox: enqueue requires a transaction (autoCommit is on)");
        }
    }

    private static Array column(
            Connection connection, List<Event> events, Function<Event, String> field)
            throws SQLException {
        return text(connection, events.stream().map(field).toList());
    }

    private static Array text(Connection connection, Collection<String> values) throws SQLException {
        return connection.createArrayOf("text", values.toArray(String[]::new));
    }
}
