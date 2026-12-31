package bench;

import io.namastack.outbox.handler.OutboxHandlerIdentity;
import io.namastack.outbox.handler.OutboxRecordMetadata;
import io.namastack.outbox.handler.OutboxTypedHandler;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/** Hands every record to the same HTTP endpoint that the Relaybox worker calls. */
@Component
@ConditionalOnProperty(name = "bench.sink", havingValue = "http", matchIfMissing = true)
class HttpHandler implements OutboxTypedHandler<Payload> {
  private final HttpClient http =
      HttpClient.newBuilder()
          .version(HttpClient.Version.HTTP_1_1)
          .connectTimeout(Duration.ofSeconds(1))
          .build();
  private final ObjectMapper json;
  private final URI url;

  HttpHandler(ObjectMapper json, @Value("${bench.url}") URI url) {
    this.json = json;
    this.url = url;
  }

  @Override
  public OutboxHandlerIdentity getTypedHandlerIdentity() {
    return new OutboxHandlerIdentity("bench");
  }

  @Override
  public void handle(Payload payload, OutboxRecordMetadata metadata) {
    var request =
        HttpRequest.newBuilder(url)
            .timeout(Duration.ofSeconds(5))
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", metadata.getRecordId())
            .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(payload)))
            .build();
    try {
      int status = http.send(request, BodyHandlers.discarding()).statusCode();
      if (status / 100 != 2) {
        throw new IllegalStateException("handler returned " + status);
      }
    } catch (IOException error) {
      throw new IllegalStateException("handler unreachable", error);
    } catch (InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted", error);
    }
  }
}
