import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.stream.Collectors;
import org.postgresql.ds.PGSimpleDataSource;
import relaybox.handler.Event;
import relaybox.handler.HandlerServer;
import relaybox.handler.Handlers;
import relaybox.handler.PermanentException;

/** The plain Java app of tests/handlers.py. */
class App {
    /** Stands in for a class that a JSON library fills. */
    record Add(String note, String then) {
        static Add decode(String json) {
            return new Add(text(json, "note"), json.contains("\"then\"") ? text(json, "then") : "ok");
        }

        private static String text(String json, String name) {
            var found =
                    java.util.regex.Pattern.compile("\"" + name + "\": \"([^\"]*)\"").matcher(json);
            if (!found.find()) {
                throw new IllegalArgumentException(name);
            }
            return found.group(1);
        }
    }

    public static void main(String[] args) throws Exception {
        URI uri = URI.create(System.getenv("DATABASE_URL"));
        String[] user = uri.getUserInfo().split(":", 2);
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setURL("jdbc:postgresql://" + uri.getAuthority().split("@")[1] + uri.getPath());
        dataSource.setUser(user[0]);
        dataSource.setPassword(user[1]);
        dataSource.setLoginTimeout(3);

        Handlers handlers =
                new Handlers("test", dataSource)
                        .on("add.v1", Add::decode, App::add)
                        .fallback(
                                "add.v1",
                                Add::decode,
                                (add, event, connection) ->
                                        record(event, connection, add.note() + ": " + event.failure()))
                        .on(
                                "bare.v1",
                                (event, connection) -> {
                                    throw new IllegalStateException("secret-in-error");
                                });
        HandlerServer server =
                HandlerServer.start(handlers, Integer.parseInt(System.getenv("HANDLER_PORT")));
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));
        System.out.println("listening on 127.0.0.1:" + server.port());
    }

    static void add(Add add, Event event, Connection connection) throws SQLException {
        record(event, connection, add.note());
        switch (add.then()) {
            case "fail" -> {
                try (var statement = connection.createStatement();
                        var gate = statement.executeQuery("SELECT 1 FROM gate")) {
                    if (!gate.next()) {
                        throw new IllegalStateException("secret-in-error");
                    }
                }
            }
            case "permanent" -> throw new PermanentException("secret-in-error");
            case "wait" -> execute(connection, "SELECT pg_advisory_xact_lock(1)");
            case "disconnect" ->
                    execute(connection, "SELECT pg_terminate_backend(pg_backend_pid())");
            case "swallow" -> {
                try {
                    execute(connection, "SELECT 1 / 0");
                } catch (SQLException ignored) {
                    // On purpose.
                }
            }
            default -> {}
        }
    }

    static void execute(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    static void record(Event event, Connection connection, String note) throws SQLException {
        try (var statement =
                connection.prepareStatement(
                        "INSERT INTO effect VALUES (?, ?, ?, ?, ?::text::jsonb, ?)")) {
            statement.setObject(1, event.id());
            statement.setString(2, event.key());
            statement.setString(3, event.type());
            statement.setLong(4, event.sequence());
            statement.setString(
                    5,
                    event.headers().entrySet().stream()
                            .map(h -> "\"%s\": \"%s\"".formatted(h.getKey(), h.getValue()))
                            .collect(Collectors.joining(",", "{", "}")));
            statement.setString(6, note);
            statement.executeUpdate();
        }
    }
}
