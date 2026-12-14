package com.tribune.demo.ecommerce.orders.config;

import com.tribune.demo.ecommerce.domain.KafkaIds;
import com.tribune.demo.ecommerce.domain.Order;
import com.tribune.demo.ecommerce.domain.Topics;
import com.tribune.demo.ecommerce.orders.service.OrderService;
import com.tribune.demo.ecommerce.utils.OrderJsonSerde;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.KafkaStreamsConfiguration;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static com.tribune.demo.ecommerce.domain.Topics.ORDERS;
import static org.apache.kafka.streams.StreamsConfig.*;

@Slf4j
@RequiredArgsConstructor
@Configuration
@EnableKafkaStreams
public class KafkaStreamConfig {

    private final OrderService orderService;

    @Bean(name = "defaultKafkaStreamsConfig")
    public KafkaStreamsConfiguration kStreamsConfig(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            Environment env) {
        log.info("Configuring Kafka Streams");
        Map<String, Object> props = new HashMap<>();
        props.put(APPLICATION_ID_CONFIG, "ms-orders-streams-app");
        props.put(BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.LongSerde.class);
        props.put(DEFAULT_VALUE_SERDE_CLASS_CONFIG, OrderJsonSerde.class);
        props.put(NUM_STREAM_THREADS_CONFIG, 3);
        applyKafkaSecurityProps(props, env);

        return new KafkaStreamsConfiguration(props);
    }

    @Bean
    public KStream<Long, Order> stream(StreamsBuilder builder) {
        Serde<Long> keySerde = Serdes.Long();
        Serde<Order> valueSerde = new OrderJsonSerde();

        KStream<Long, Order> paymentStream = builder
                .stream(Topics.PAYMENTS, Consumed.with(keySerde, valueSerde));

        KStream<Long, Order> stockStream = builder
                .stream(Topics.STOCK, Consumed.with(keySerde, valueSerde));

        paymentStream.join(
                        stockStream,
                        orderService::confirm,
                        JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofSeconds(10)),
                        StreamJoined.with(keySerde, valueSerde, valueSerde)
                )
                .peek((k, v) -> log.info("Kafka stream match: key[{}],value[{}]", k, v))
                .to(ORDERS);

        return paymentStream;
    }

    @Bean
    public KTable<Long, Order> table(StreamsBuilder builder) {
        KeyValueBytesStoreSupplier store = Stores.persistentKeyValueStore(KafkaIds.ORDERS);

        Serde<Long> keySerde = Serdes.Long();
        Serde<Order> valueSerde = new OrderJsonSerde();

        KStream<Long, Order> stream = builder
                .stream(ORDERS, Consumed.with(keySerde, valueSerde))
                .peek((k, v) -> log.info("Kafka persistence table: key[{}],value[{}]", k, v));

        return stream.toTable(Materialized.<Long, Order>as(store)
                .withKeySerde(keySerde)
                .withValueSerde(valueSerde));
    }

    private void applyKafkaSecurityProps(Map<String, Object> props, Environment env) {
        putIfPresent(props, "security.protocol", env.getProperty("spring.kafka.properties.security.protocol"));
        putIfPresent(props, "sasl.mechanism", env.getProperty("spring.kafka.properties.sasl.mechanism"));
        putIfPresent(props, "sasl.jaas.config", env.getProperty("spring.kafka.properties.sasl.jaas.config"));
        String trustStoreLocation = env.getProperty("spring.kafka.ssl.trust-store-location");
        if (trustStoreLocation != null && !trustStoreLocation.isBlank()) {
            props.put("ssl.truststore.location", trustStoreLocation.replaceFirst("^file:", ""));
        }
        putIfPresent(props, "ssl.truststore.password", env.getProperty("spring.kafka.ssl.trust-store-password"));
        putIfPresent(props, "ssl.truststore.type", env.getProperty("spring.kafka.ssl.trust-store-type"));
    }

    private void putIfPresent(Map<String, Object> props, String key, String value) {
        if (value != null && !value.isBlank()) {
            props.put(key, value);
        }
    }
}