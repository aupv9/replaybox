import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Scope;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import relaybox.Relaybox;

public class Client {
    static final String KIND = "order.created.v1";
    static final String PAYLOAD = System.getenv("PAYLOAD");
    static final StringBuilder IDS = new StringBuilder();

    static UUID write(Connection connection, String name, String json) throws SQLException {
        try (PreparedStatement insert = connection.prepareStatement("INSERT INTO business VALUES (?)")) {
            insert.setString(1, name);
            insert.executeUpdate();
        }
        return Relaybox.enqueue(connection, name, KIND, json);
    }

    static void add(Connection connection, String name, Map<String, String> headers, Instant deliverAt)
            throws SQLException {
        print(name, Relaybox.enqueue(connection, "java-" + name, KIND, PAYLOAD, headers, deliverAt));
        connection.commit();
    }

    static void print(String name, Object ids) {
        String json =
                ids instanceof List<?> list
                        ? list.stream().map(id -> "\"" + id + "\"").collect(Collectors.joining(",", "[", "]"))
                        : "\"" + ids + "\"";
        IDS.append(IDS.isEmpty() ? "{" : ",").append("\"" + name + "\":" + json);
    }

    static Scope span(TraceState state) {
        String[] parent = System.getenv("TRACEPARENT").split("-");
        TraceFlags flags = TraceFlags.fromHex(parent[3], 0);
        return Span.wrap(SpanContext.create(parent[1], parent[2], flags, state)).makeCurrent();
    }

    /** The client has no JSON library, but PostgreSQL has. */
    static Map<String, String> headers(Connection connection) throws SQLException {
        try (PreparedStatement query =
                connection.prepareStatement("SELECT * FROM jsonb_each_text(?::jsonb)")) {
            query.setString(1, System.getenv("HEADERS"));
            Map<String, String> headers = new java.util.HashMap<>();
            try (ResultSet rows = query.executeQuery()) {
                while (rows.next()) headers.put(rows.getString(1), rows.getString(2));
            }
            return Map.copyOf(headers);
        }
    }

    interface Call {
        void run() throws Exception;
    }

    static void rejectsAutoCommit(Call call) throws Exception {
        try {
            call.run();
        } catch (IllegalStateException expected) {
            return;
        }
        throw new AssertionError("autoCommit connection was accepted");
    }

    public static void main(String[] args) throws Exception {
        URI url = URI.create(System.getenv("DATABASE_URL"));
        String[] login = url.getUserInfo().split(":", 2);
        String jdbc = "jdbc:postgresql://" + url.getHost() + ":" + url.getPort() + url.getPath();

        try (Connection connection = DriverManager.getConnection(jdbc, login[0], login[1])) {
            rejectsAutoCommit(() -> Relaybox.enqueue(connection, "java-none", KIND, PAYLOAD));
            rejectsAutoCommit(
                    () ->
                            Relaybox.enqueueMany(
                                    connection,
                                    List.of(new Relaybox.Event("java-none", KIND, PAYLOAD)),
                                    null));

            connection.setAutoCommit(false);
            print("commit", write(connection, "java-commit", PAYLOAD));
            connection.commit();

            write(connection, "java-rollback", PAYLOAD);
            connection.rollback();

            try {
                write(connection, "java-invalid", "{not json");
                throw new AssertionError("invalid payload was accepted");
            } catch (SQLException expected) {
                if (!"22P02".equals(expected.getSQLState())) throw expected;
            }
            connection.rollback();

            Map<String, String> headers = headers(connection);
            add(connection, "headers", headers, null);
            add(connection, "delay", null, Instant.parse(System.getenv("DELIVER_AT")));

            List<Relaybox.Event> events =
                    List.of(
                            new Relaybox.Event("java-many-b", KIND, "{\"n\":0}"),
                            new Relaybox.Event("java-many-b", KIND, "{\"n\":1}"),
                            new Relaybox.Event("java-many-a", KIND, "{\"n\":2}"));
            try (Scope scope = span(TraceState.getDefault())) {
                print("many", Relaybox.enqueueMany(connection, events, headers));
                if (!Relaybox.enqueueMany(connection, List.of(), null).isEmpty()) {
                    throw new AssertionError("ids without events");
                }
                connection.commit();
            }
            try (Scope scope = span(TraceState.builder().put("vendor", "x").build())) {
                add(connection, "trace", null, null);
                add(connection, "explicit", Map.of("TraceParent", System.getenv("EXPLICIT")), null);
            }
            String x = "x".repeat(200);
            TraceState state = TraceState.builder().put("a", x).put("b", x).put("c", x).build();
            try (Scope scope = span(state)) {
                add(connection, "long", null, null);
            }
            // The adapter once more, from a class loader without OpenTelemetry.
            URL adapter = Relaybox.class.getProtectionDomain().getCodeSource().getLocation();
            try (Scope scope = span(TraceState.getDefault());
                    URLClassLoader alone =
                            new URLClassLoader(new URL[] {adapter}, ClassLoader.getPlatformClassLoader())) {
                Method enqueue =
                        alone.loadClass("relaybox.Relaybox")
                                .getMethod("enqueue", Connection.class, String.class, String.class, String.class);
                print("plain", enqueue.invoke(null, connection, "java-plain", KIND, PAYLOAD));
                connection.commit();
            }
            System.out.println(IDS.append("}"));
        }
    }
}
