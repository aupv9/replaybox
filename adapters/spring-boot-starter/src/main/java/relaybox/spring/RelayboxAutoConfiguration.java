package relaybox.spring;

import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.DefaultTransactionDefinition;
import relaybox.handler.Handlers;
import tools.jackson.databind.json.JsonMapper;

@AutoConfiguration(
        after = {
            DataSourceAutoConfiguration.class,
            DataSourceTransactionManagerAutoConfiguration.class,
            JacksonAutoConfiguration.class
        },
        afterName = "org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration")
@ConditionalOnSingleCandidate(DataSource.class)
@EnableConfigurationProperties(RelayboxProperties.class)
public class RelayboxAutoConfiguration {
    @Bean
    EventTypes outboxEventTypes(RelayboxProperties properties) {
        return new EventTypes(properties.getTypes());
    }

    @Bean
    @ConditionalOnMissingBean
    Outbox outbox(
            DataSource dataSource,
            JsonMapper json,
            EventTypes types,
            ObjectProvider<OutboxHeadersProvider> providers) {
        return new Outbox(dataSource, json, types, providers);
    }

    @Bean
    EndedTransactions outboxEndedTransactions(
            DataSource dataSource, ObjectProvider<ConfigurableTransactionManager> managers) {
        return new EndedTransactions(dataSource, managers);
    }

    @Bean
    OutboxEventListener outboxEventListener(Outbox outbox) {
        return new OutboxEventListener(outbox);
    }

    @Bean
    OutboxHandlerServer outboxHandlerServer(
            ConfigurableListableBeanFactory beans,
            Environment environment,
            RelayboxProperties properties,
            JsonMapper json,
            EventTypes types,
            DataSource dataSource,
            PlatformTransactionManager transactionManager) {
        if (properties.getConsumer() == null) {
            properties.setConsumer(environment.getProperty("spring.application.name"));
        }
        return new OutboxHandlerServer(
                beans,
                properties,
                json,
                types,
                work -> inTransaction(transactionManager, dataSource, work));
    }

    /** Like TransactionTemplate, which does not allow checked exceptions. */
    private static void inTransaction(
            PlatformTransactionManager manager, DataSource dataSource, Handlers.Transactions.Work work)
            throws Exception {
        TransactionStatus status = manager.getTransaction(new DefaultTransactionDefinition());
        try {
            work.run(Outbox.requireTransaction(dataSource));
        } catch (Throwable error) {
            try {
                manager.rollback(status);
            } catch (RuntimeException suppressed) {
                error.addSuppressed(suppressed);
            }
            throw error;
        }
        manager.commit(status);
    }
}
