package relaybox;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;

public final class Relaybox {
    private Relaybox() {}

    public static UUID enqueue(Connection connection, String key, String kind, String json)
            throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalStateException("relaybox: enqueue requires a transaction (autoCommit is on)");
        }
        try (PreparedStatement statement =
                connection.prepareStatement("SELECT relaybox.enqueue(?, ?, ?::text::jsonb)")) {
            statement.setString(1, key);
            statement.setString(2, kind);
            statement.setString(3, json);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getObject(1, UUID.class);
            }
        }
    }
}
