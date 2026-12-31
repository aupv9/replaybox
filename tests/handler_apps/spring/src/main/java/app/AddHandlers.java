package app;

import java.sql.Connection;
import java.sql.SQLException;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import relaybox.handler.Event;
import relaybox.handler.PermanentException;
import relaybox.spring.OutboxFallbackHandler;
import relaybox.spring.OutboxHandler;
import tools.jackson.databind.json.JsonMapper;

@Component
class AddHandlers {
    record Add(String note, String then) {}

    private final JdbcClient jdbc;
    private final JsonMapper json;

    AddHandlers(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    @OutboxHandler("add.v1")
    void add(Add add, Event event) {
        record(event, add.note());
        switch (add.then() == null ? "ok" : add.then()) {
            case "fail" -> {
                if (jdbc.sql("SELECT 1 FROM gate").query(Integer.class).list().isEmpty()) {
                    throw new IllegalStateException("secret-in-error");
                }
            }
            case "permanent" -> throw new PermanentException("secret-in-error");
            case "wait" -> run("SELECT pg_advisory_xact_lock(1)");
            case "disconnect" -> run("SELECT pg_terminate_backend(pg_backend_pid())");
            case "swallow" -> {
                try {
                    run("SELECT 1 / 0");
                } catch (DataAccessException ignored) {
                    // On purpose.
                }
            }
            default -> {}
        }
    }

    @OutboxFallbackHandler("add.v1")
    void addFallback(Event event, Add add) {
        record(event, add.note() + ": " + event.failure());
    }

    @OutboxHandler("bare.v1")
    void bare(Connection connection) throws SQLException {
        throw new SQLException("secret-in-error");
    }

    private void run(String sql) {
        jdbc.sql(sql).query((row, number) -> 0).list();
    }

    private void record(Event event, String note) {
        jdbc.sql("INSERT INTO effect VALUES (?, ?, ?, ?, ?::text::jsonb, ?)")
                .params(
                        event.id(),
                        event.key(),
                        event.type(),
                        event.sequence(),
                        json.writeValueAsString(event.headers()),
                        note)
                .update();
    }
}
