package io.keychain.queue;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.convention.TestBean;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class QueueHttpTest {
    @Autowired TestRestTemplate http;
    @TestBean QueueClock queueClock;

    static QueueClock queueClock() {
        return new TestClock();
    }

    private JsonNode post(String url, Object body, int expected) {
        var response = http.postForEntity("/queues" + url, body, JsonNode.class);
        assertThat(response.getStatusCode().value()).as(url + " " + response.getBody()).isEqualTo(expected);
        return response.getBody();
    }

    private void create(String name) {
        post("", Map.of("name", name, "visibilityTimeoutMs", 30_000, "retryLimit", 1), 201);
    }

    @Test void roundTripAndPrometheusScrape() {
        create("mail");
        post("", Map.of("name", "mail", "visibilityTimeoutMs", 1, "retryLimit", 0), 409);
        post("/mail/dequeue", null, 204);
        String payload = "hello\n世界 \"quoted\"";
        var job = post("/mail/messages", Map.of("payload", payload, "priority", "HIGH", "ttlMs", 60_000), 201);
        long id = job.get("messageId").asLong();
        var claim = post("/mail/dequeue", null, 200);
        assertThat(claim.get("messageId").asLong()).isEqualTo(id);
        assertThat(claim.get("deliveryNumber").asInt()).isOne();
        assertThat(claim.get("payload").asText()).isEqualTo(payload);
        assertThat(claim.get("priority").asText()).isEqualTo("HIGH");
        assertThat(claim.get("leaseUntilMs").asLong()).isEqualTo(queueClock.epochMillis() + 30_000);
        post("/mail/dequeue", null, 204);
        String url = "/mail/messages/" + id + "/ack";
        post(url, Map.of("receipt", "stale"), 409);
        var receipt = Map.of("receipt", claim.get("receipt").asText());
        post(url, receipt, 204);
        post(url, receipt, 409);
        var scrape = http.getForEntity("/metrics", String.class);
        assertThat(scrape.getHeaders().getContentType().toString()).startsWith("text/plain");
        assertThat(scrape.getBody()).contains(
                "queue_ready_messages{queue=\"mail\",priority=\"HIGH\"} 0\n",
                "queue_ready_messages{queue=\"mail\",priority=\"MEDIUM\"} 0\n",
                "queue_ready_messages{queue=\"mail\",priority=\"LOW\"} 0\n",
                "queue_in_flight_messages{queue=\"mail\"} 0\n",
                "queue_oldest_ready_age_seconds{queue=\"mail\"} 0.0\n",
                "queue_dead_lettered_total{queue=\"mail\"} 0\n",
                "queue_expired_total{queue=\"mail\"} 0\n",
                "queue_enqueued_per_second{queue=\"mail\"} " + (1.0 / 60) + "\n",
                "queue_acknowledged_per_second{queue=\"mail\"} " + (1.0 / 60) + "\n")
                .doesNotContain(payload, claim.get("receipt").asText());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "bad/name", ".", "..", "bad\"label", "has spaces"})
    void invalidQueueNames(String name) {
        post("", Map.of("name", name, "visibilityTimeoutMs", 1000, "retryLimit", 1), 400);
    }

    @Test void rejectedInputsDoNotCreateOrEnqueueWork() {
        post("", Map.of("name", "invalid"), 400);
        post("", Map.of("name", "invalid", "visibilityTimeoutMs", 0, "retryLimit", 0), 400);
        post("", Map.of("name", "invalid", "visibilityTimeoutMs", 100, "retryLimit", -1), 400);
        post("/invalid/dequeue", null, 404);
        create("valid");
        post("/valid/messages", Map.of("payload", "x", "priority", "URGENT"), 400);
        post("/valid/messages", Map.of("payload", "x", "priority", 0), 400);
        post("/valid/messages", Map.of("payload", "x", "priority", "HIGH", "ttlMs", 0), 400);
        post("/valid/messages", Map.of("payload", "x", "priority", "HIGH", "ttlMs", Long.MAX_VALUE), 400);
        post("/valid/messages", Map.of("payload", "x", "priority", "HIGH", "ttlMs", 1.5), 400);
        post("/valid/messages", Map.of("priority", "LOW"), 400);
        post("/valid/messages", Map.of("payload", 123, "priority", "LOW"), 400);
        post("/valid/messages", Map.of("payload", true, "priority", "LOW"), 400);
        post("/valid/messages", Map.of("payload", "x", "priority", "LOW", "ttlMs", "123"), 400);
        post("/valid/messages/1/ack", Map.of(), 400);
        post("/valid/dequeue", null, 204);
    }

    @Test void independentQueuesCannotAcknowledgeEachOthersWork() {
        create("orders");
        create("payments");
        for (String name : List.of("orders", "payments")) {
            post("/" + name + "/messages", Map.of("payload", "", "priority", "LOW"), 201);
        }
        var a = post("/orders/dequeue", null, 200);
        var b = post("/payments/dequeue", null, 200);
        assertThat(a.get("messageId")).isNotEqualTo(b.get("messageId"));
        var receipt = Map.of("receipt", a.get("receipt").asText());
        String ack = "/messages/" + a.get("messageId").asLong() + "/ack";
        post("/payments" + ack, receipt, 409);
        post("/orders" + ack, receipt, 204);
        post("/payments/messages/" + b.get("messageId").asLong() + "/ack",
                Map.of("receipt", b.get("receipt").asText()), 204);
    }

    @Test void unacceptableResponseCannotEnqueueOrSpendAnAttempt() {
        create("negotiation");
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setAccept(List.of(MediaType.TEXT_PLAIN));
        var job = Map.of("payload", "untouched", "priority", "HIGH");
        var rejected = http.postForEntity("/queues/negotiation/messages",
                new HttpEntity<>(job, headers), String.class);
        assertThat(rejected.getStatusCode().value()).isEqualTo(406);
        post("/negotiation/dequeue", null, 204);

        post("/negotiation/messages", job, 201);
        var claim = http.postForEntity("/queues/negotiation/dequeue",
                new HttpEntity<>(headers), String.class);
        assertThat(claim.getStatusCode().value()).isEqualTo(406);
        assertThat(post("/negotiation/dequeue", null, 200).get("deliveryNumber").asInt()).isOne();
    }

    @Test void trailingJsonIsRejectedBeforeEnqueue() {
        create("trailing");
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        String input = """
                {"payload":"first","priority":"HIGH"} {"payload":"second","priority":"LOW"}
                """;
        post("/trailing/messages", new HttpEntity<>(input, headers), 400);
        post("/trailing/dequeue", null, 204);
    }
}
