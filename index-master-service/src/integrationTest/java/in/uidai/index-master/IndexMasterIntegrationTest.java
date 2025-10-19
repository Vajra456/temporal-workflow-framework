package in.uidai.index-master;


import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 1,
        topics = {
                Constants.Topics.INDEX_MASTER_TASKS,
                Constants.Topics.INDEX_MASTER_REPLIES
        }
)
class IndexMasterIntegrationTest {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Test
    void shouldProcessIndexMasterTaskForValidTask() throws Exception {
        String correlationId = UUID.randomUUID().toString();
        String discountCode = "SUMMER10";

        // Listen to the Replies topic
        Consumer<String, DiscountQueryReply> consumer = createReplyConsumer();
        consumer.subscribe(Collections.singletonList(Constants.Topics.DISCOUNT_SERVICE_REPLIES));

        // Send a task command
        DiscountQueryCommand command = new DiscountQueryCommand(correlationId, discountCode);
        kafkaTemplate.send(Constants.Topics.DISCOUNT_SERVICE_QUERIES, correlationId, command).get();

        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    ConsumerRecords<String, DiscountQueryReply> records = consumer.poll(Duration.ofMillis(500));

                    DiscountQueryReply reply = null;
                    for (ConsumerRecord<String, DiscountQueryReply> record : records) {
                        if (correlationId.equals(record.value().correlationId())) {
                            reply = record.value();
                            break;
                        }
                    }

                    assertThat(reply).isNotNull();
                    assertThat(reply.correlationId()).isEqualTo(correlationId);
                    assertThat(reply.found()).isTrue();
                    assertThat(reply.percentage()).isEqualTo(new BigDecimal("10.00"));
                    assertThat(reply.code()).isEqualTo(discountCode);
                    assertThat(reply.validUntil()).isNotNull();
                    assertThat(reply.errorMessage()).isNull();
                });

        consumer.close();
    }

    @Test
    void shouldProcessIndexMasterTaskForInValidTask() throws Exception {
        String correlationId = UUID.randomUUID().toString();
        String discountCode = "INVALID_CODE";

        Consumer<String, DiscountQueryReply> consumer = createReplyConsumer();
        consumer.subscribe(Collections.singletonList(Constants.Topics.DISCOUNT_SERVICE_REPLIES));

        DiscountQueryCommand command = new DiscountQueryCommand(correlationId, discountCode);
        kafkaTemplate.send(Constants.Topics.DISCOUNT_SERVICE_QUERIES, correlationId, command).get();

        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    ConsumerRecords<String, DiscountQueryReply> records = consumer.poll(Duration.ofMillis(500));

                    DiscountQueryReply reply = null;
                    for (ConsumerRecord<String, DiscountQueryReply> record : records) {
                        if (correlationId.equals(record.value().correlationId())) {
                            reply = record.value();
                            break;
                        }
                    }

                    assertThat(reply).isNotNull();
                    assertThat(reply.correlationId()).isEqualTo(correlationId);
                    assertThat(reply.found()).isFalse();
                    assertThat(reply.percentage()).isNull();
                    assertThat(reply.code()).isNull();
                    assertThat(reply.validUntil()).isNull();
                    assertThat(reply.errorMessage()).contains("Discount code not found or expired");
                });

        consumer.close();
    }

}