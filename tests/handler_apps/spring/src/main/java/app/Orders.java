package app;

import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.List;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import relaybox.spring.Outbox;
import relaybox.spring.OutboxEvent;
import relaybox.spring.OutboxHandler;
import relaybox.spring.OutboxOptions;

/** Writes events in every way there is. The response is the name of the exception, if any. */
@RestController
class Orders {
    @OutboxEvent(
            value = "order.created.v1",
            key = "'order:' + orderId",
            headers = {
                @OutboxEvent.Header(name = "region", value = "#this.region"),
                @OutboxEvent.Header(name = "absent", value = "null")
            })
    record Created(String orderId, String region) {}

    record Renamed(String orderId) {}

    record Unnamed(String orderId) {}

    @OutboxEvent("order.keyless.v1")
    record Keyless(String orderId) {}

    @Entity(name = "business")
    @Table(name = "business")
    static class Business {
        @Id String name;
    }

    /** With JPA the row is only written when the transaction commits. */
    @Component
    static class Store {
        private final ObjectProvider<EntityManager> jpa;
        private final JdbcClient jdbc;

        Store(ObjectProvider<EntityManager> jpa, JdbcClient jdbc) {
            this.jpa = jpa;
            this.jdbc = jdbc;
        }

        void save(String name) {
            EntityManager manager = jpa.getIfAvailable();
            if (manager == null) {
                jdbc.sql("INSERT INTO business VALUES (?)").param(name).update();
            } else {
                Business row = new Business();
                row.name = name;
                manager.persist(row);
            }
        }

        /** A proxy, and a type that comes from the payload class. */
        @Transactional
        @OutboxHandler
        public void ship(Created order) {
            save("shipped " + order.orderId());
        }
    }

    private final Outbox outbox;
    private final ApplicationEventPublisher publisher;
    private final Store store;
    private final TransactionTemplate transaction;
    private final DataSource dataSource;
    private final JdbcClient jdbc;
    private volatile boolean refusedAfterRollback;

    Orders(
            Outbox outbox,
            ApplicationEventPublisher publisher,
            Store store,
            PlatformTransactionManager transactions,
            DataSource dataSource,
            JdbcClient jdbc) {
        this.outbox = outbox;
        this.publisher = publisher;
        this.store = store;
        this.transaction = new TransactionTemplate(transactions);
        this.dataSource = dataSource;
        this.jdbc = jdbc;
    }

    @PostMapping("/orders/{mode}")
    String order(@PathVariable String mode) {
        var options =
                OutboxOptions.DEFAULT
                        .withHeader("region", "eu")
                        .withDeliverAt(Instant.parse("2100-01-01T00:00:00Z"));
        try {
            switch (mode) {
                case "commit" ->
                        inTransaction(mode, () -> outbox.schedule(new Created(mode, "eu"), "K"));
                case "options" ->
                        inTransaction(
                                mode,
                                () -> outbox.schedule(new Unnamed(mode), "K", options.withType("t.v1")));
                case "rollback" ->
                        inTransaction(
                                mode,
                                () -> {
                                    outbox.schedule(new Created(mode, "eu"), "K");
                                    throw new UnsupportedOperationException();
                                });
                case "constraint" ->
                        // The same primary key as "commit".
                        inTransaction(
                                "commit", () -> outbox.schedule(new Created(mode, "eu"), "K"));
                case "event" ->
                        inTransaction(mode, () -> publisher.publishEvent(new Created(mode, "eu")));
                case "event-rollback" ->
                        inTransaction(
                                mode,
                                () -> {
                                    publisher.publishEvent(new Created(mode, "eu"));
                                    throw new UnsupportedOperationException();
                                });
                case "many" ->
                        inTransaction(
                                mode,
                                () ->
                                        outbox.scheduleMany(
                                                IntStream.range(0, 5)
                                                        .mapToObj(n -> new Renamed("" + n))
                                                        .toList(),
                                                order -> "K" + Integer.parseInt(order.orderId()) % 2));
                case "many-delayed" ->
                        inTransaction(
                                mode,
                                () -> outbox.scheduleMany(List.of(new Renamed("")), o -> "K", options));
                case "before-commit", "after-commit", "after-rollback", "after-commit-new" ->
                        transaction.executeWithoutResult(
                                status -> {
                                    if (mode.equals("after-rollback")) {
                                        status.setRollbackOnly();
                                    }
                                    TransactionSynchronizationManager.registerSynchronization(
                                            new Late(mode));
                                });
                case "savepoint" -> {
                    var nested = new TransactionTemplate(transaction.getTransactionManager());
                    nested.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
                    transaction.executeWithoutResult(
                            status -> {
                                nested.executeWithoutResult(inner -> {});
                                outbox.schedule(new Created(mode, "eu"), "K");
                            });
                }
                case "unnamed" ->
                        inTransaction(mode, () -> outbox.schedule(new Unnamed(mode), "K"));
                case "keyless" ->
                        inTransaction(mode, () -> publisher.publishEvent(new Keyless(mode)));
                case "no-transaction" -> outbox.schedule(new Created(mode, "eu"), "K");
                case "event-no-transaction" -> publisher.publishEvent(new Created(mode, "eu"));
                case "other-transaction" ->
                        new TransactionTemplate(
                                        new DataSourceTransactionManager(
                                                new DelegatingDataSource(dataSource)))
                                .executeWithoutResult(
                                        status -> {
                                            // Binds a connection of its own to the thread.
                                            jdbc.sql("SELECT 1").query(Integer.class).single();
                                            outbox.schedule(new Created(mode, "eu"), "K");
                                        });
                default -> throw new IllegalArgumentException(mode);
            }
            return refusedAfterRollback ? "refused" : "ok";
        } catch (RuntimeException error) {
            return error.getClass().getSimpleName();
        }
    }

    /** Writes an event when the transaction is about to end or has ended. */
    private class Late implements TransactionSynchronization {
        private final String mode;

        Late(String mode) {
            this.mode = mode;
        }

        @Override
        public void beforeCommit(boolean readOnly) {
            if (mode.equals("before-commit")) {
                write();
            }
        }

        @Override
        public void afterCommit() {
            if (mode.equals("after-commit")) {
                write();
            } else if (mode.equals("after-commit-new")) {
                var other = new TransactionTemplate(transaction.getTransactionManager());
                other.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
                other.executeWithoutResult(status -> write());
            }
        }

        @Override
        public void afterCompletion(int status) {
            if (mode.equals("after-rollback")) {
                try {
                    write();
                } catch (IllegalStateException expected) {
                    // Spring only logs what is thrown here.
                    refusedAfterRollback = true;
                }
            }
        }

        private void write() {
            outbox.schedule(new Created(mode, "eu"), "K");
        }
    }

    private void inTransaction(String name, Runnable schedule) {
        transaction.executeWithoutResult(
                status -> {
                    store.save(name);
                    schedule.run();
                });
    }
}
