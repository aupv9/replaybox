import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.net.URI;
import java.util.UUID;
import relaybox.Relaybox;

public class Client {
    static final String KIND = "order.created.v1";

    static UUID write(Connection connection, String name, String json) throws SQLException {
        try (PreparedStatement insert = connection.prepareStatement("INSERT INTO business VALUES (?)")) {
            insert.setString(1, name);
            insert.executeUpdate();
        }
        return Relaybox.enqueue(connection, name, KIND, json);
    }

    public static void main(String[] args) throws Exception {
        String payload = System.getenv("PAYLOAD");
        URI url = URI.create(System.getenv("DATABASE_URL"));
        String[] login = url.getUserInfo().split(":", 2);
        String jdbc = "jdbc:postgresql://" + url.getHost() + ":" + url.getPort() + url.getPath();

        try (Connection connection = DriverManager.getConnection(jdbc, login[0], login[1])) {
            try {
                Relaybox.enqueue(connection, "java-autocommit", KIND, payload);
                throw new AssertionError("autoCommit connection was accepted");
            } catch (IllegalStateException expected) {
                // Đúng hợp đồng.
            }

            connection.setAutoCommit(false);
            UUID id = write(connection, "java-commit", payload);
            connection.commit();

            write(connection, "java-rollback", payload);
            connection.rollback();

            try {
                write(connection, "java-invalid", "{not json");
                throw new AssertionError("invalid payload was accepted");
            } catch (SQLException expected) {
                if (!"22P02".equals(expected.getSQLState())) throw expected;
            }
            connection.rollback();

            System.out.println(id);
        }
    }
}
