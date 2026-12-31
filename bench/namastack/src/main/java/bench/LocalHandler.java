package bench;

import io.namastack.outbox.handler.OutboxHandlerIdentity;
import io.namastack.outbox.handler.OutboxRecordMetadata;
import io.namastack.outbox.handler.OutboxTypedHandler;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Does the simulated work inside the application, without a request or an inbox. This is the
 * least that a handler can cost, so it shows the upper bound of the library.
 */
@Component
@ConditionalOnProperty(name = "bench.sink", havingValue = "local")
class LocalHandler implements OutboxTypedHandler<Payload> {
  private final ConcurrentLinkedQueue<String> finished = new ConcurrentLinkedQueue<>();
  private final HttpClient http = HttpClient.newHttpClient();
  private final long workMillis;
  private final URI ledger;

  LocalHandler(@Value("${bench.work-ms}") long workMillis, @Value("${bench.url}") URI url) {
    this.workMillis = workMillis;
    this.ledger = url.resolve("/ledger");
  }

  @Override
  public OutboxHandlerIdentity getTypedHandlerIdentity() {
    return new OutboxHandlerIdentity("bench");
  }

  @Override
  public void handle(Payload payload, OutboxRecordMetadata metadata) {
    // On Linux this is CLOCK_MONOTONIC, the clock that the load generator reads too.
    long started = System.nanoTime();
    try {
      Thread.sleep(workMillis);
    } catch (InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted", error);
    }
    finished.add(metadata.getRecordId() + " " + started + " " + System.nanoTime());
  }

  @Scheduled(fixedDelay = 100)
  void report() throws Exception {
    var lines = new StringBuilder();
    for (String line = finished.poll(); line != null; line = finished.poll()) {
      lines.append(line).append('\n');
    }
    if (!lines.isEmpty()) {
      http.send(
          HttpRequest.newBuilder(ledger)
              .POST(HttpRequest.BodyPublishers.ofString(lines.toString()))
              .build(),
          BodyHandlers.discarding());
    }
  }
}
