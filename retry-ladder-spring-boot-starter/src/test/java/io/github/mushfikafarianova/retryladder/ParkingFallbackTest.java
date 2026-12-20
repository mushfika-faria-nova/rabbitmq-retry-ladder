package io.github.mushfikafarianova.retryladder;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import io.github.mushfikafarianova.retryladder.RetryLadderProperties.QueueType;

/**
 * The last-resort path: the app's queue rejects a message and RabbitMQ moves it to the parking queue
 * (decision 2). The queues are declared exactly as {@link Topology} declares them.
 *
 * <p>What this proves: a quorum app queue is declared with at-least-once dead-lettering and reject-publish,
 * a classic one is not, RabbitMQ 4.1 accepts these settings, and a rejected message reaches the parking queue.
 * What it does not prove: that no message is lost when the parking queue is unavailable. A single-node test
 * broker cannot show that. In a trial, an unroutable or a full parking queue gave the same result with and
 * without the settings.
 */
@Testcontainers
class ParkingFallbackTest {

    @Container
    static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:4.1-management");

    static CachingConnectionFactory connectionFactory;
    static RabbitAdmin admin;
    static RabbitTemplate template;

    @BeforeAll
    static void connect() {
        connectionFactory = new CachingConnectionFactory(RABBIT.getHost(), RABBIT.getAmqpPort());
        connectionFactory.setUsername(RABBIT.getAdminUsername());
        connectionFactory.setPassword(RABBIT.getAdminPassword());
        connectionFactory.setPublisherConfirmType(CachingConnectionFactory.ConfirmType.SIMPLE);
        admin = new RabbitAdmin(connectionFactory);
        template = new RabbitTemplate(connectionFactory);
    }

    @AfterAll
    static void disconnect() {
        connectionFactory.destroy();
    }

    @Test
    void aQuorumAppQueueAsksForAtLeastOnceAndARejectedMessageIsParked() throws Exception {
        declare("fallback-q", "fallbackq", QueueType.QUORUM);

        String settings = queueSettings("fallback-q-orders");
        assertThat(settings).contains("x-dead-letter-strategy", "at-least-once", "x-overflow", "reject-publish");

        send("fallback-q-orders", "m-1");
        template.execute(channel -> {
            var got = channel.basicGet("fallback-q-orders", false);
            assertThat(got).as("message delivered to the app").isNotNull();
            channel.basicReject(got.getEnvelope().getDeliveryTag(), false);
            return null;
        });

        Message parked = template.receive("fallback-q-orders.dlq", 15_000);
        assertThat(parked).as("message in the parking queue").isNotNull();
        assertThat(parked.getMessageProperties().getMessageId()).isEqualTo("m-1");
    }

    @Test
    void aClassicAppQueueKeepsRabbitMqsDefaultStrategy() throws Exception {
        declare("fallback-c", "fallbackc", QueueType.CLASSIC);

        assertThat(queueSettings("fallback-c-orders")).doesNotContain("x-dead-letter-strategy", "x-overflow");
    }

    private static void declare(String prefix, String queuePrefix, QueueType type) {
        QueuePlan plan = new QueuePlan(prefix + "-orders", List.of(Duration.ofSeconds(1)), Duration.ofMinutes(1), 10);
        List<Declarable> declarables = new Topology(queuePrefix).declarables(List.of(plan), type);
        for (Declarable d : declarables) {
            if (d instanceof Exchange e) {
                admin.declareExchange(e);
            } else if (d instanceof Queue q) {
                admin.declareQueue(q);
            } else if (d instanceof Binding b) {
                admin.declareBinding(b);
            }
        }
    }

    private static void send(String queue, String messageId) {
        MessageProperties props = new MessageProperties();
        props.setMessageId(messageId);
        template.invoke(t -> {
            t.send("", queue, new Message("{}".getBytes(StandardCharsets.UTF_8), props));
            t.waitForConfirmsOrDie(5_000);
            return null;
        });
    }

    /** The arguments the broker holds for a queue, as one line of text. */
    private static String queueSettings(String queue) throws Exception {
        String out = RABBIT.execInContainer("rabbitmqctl", "-q", "list_queues", "name", "arguments").getStdout();
        for (String line : out.split("\n")) {
            if (line.startsWith(queue + "\t")) {
                return line;
            }
        }
        throw new IllegalStateException("queue not found: " + queue);
    }
}
