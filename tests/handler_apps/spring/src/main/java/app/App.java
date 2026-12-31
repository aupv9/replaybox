package app;

import java.net.URI;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.event.SimpleApplicationEventMulticaster;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import relaybox.spring.OutboxHeadersProvider;

/** The Spring Boot app of tests/handlers.py, with JPA or only JDBC. */
@SpringBootApplication
public class App {
    public static void main(String[] args) {
        URI uri = URI.create(System.getenv("DATABASE_URL"));
        String[] user = uri.getUserInfo().split(":", 2);
        System.setProperty(
                "spring.datasource.url",
                "jdbc:postgresql://" + uri.getAuthority().split("@")[1] + uri.getPath());
        System.setProperty("spring.datasource.username", user[0]);
        System.setProperty("spring.datasource.password", user[1]);
        SpringApplication.run(App.class, args);
    }

    /** The listener for @OutboxEvent has to stay in the thread of the publisher anyway. */
    @Bean
    SimpleApplicationEventMulticaster applicationEventMulticaster() {
        var multicaster = new SimpleApplicationEventMulticaster();
        multicaster.setTaskExecutor(new SimpleAsyncTaskExecutor());
        return multicaster;
    }

    @Bean
    OutboxHeadersProvider tenant() {
        return () -> Map.of("tenant", "7", "region", "default");
    }
}
