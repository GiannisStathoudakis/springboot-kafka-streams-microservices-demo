package com.tribune.demo.ecommerce.orders.config;

import com.tribune.demo.ecommerce.domain.Order;
import com.tribune.demo.ecommerce.utils.OrderJsonSerializer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.task.TaskExecutor;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@Configuration
@EnableKafka
public class KafkaConfig {

    @Bean
    public ConsumerFactory<Long, Order> consumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            Environment env) {
        log.info("Configuring consumer factory for bootstrap servers: {}", bootstrapServers);
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ms-orders");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        applyKafkaSecurityProps(props, env);

        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<Long, Order>> kafkaListenerContainerFactory(
            ConsumerFactory<Long, Order> consumerFactory) {
        log.info("Configuring kafka listener container factory");
        ConcurrentKafkaListenerContainerFactory<Long, Order> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        return factory;
    }

    @Bean
    public ProducerFactory<Long, Order> producerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            Environment env) {
        log.info("Configuring producer factory for bootstrap servers: {}", bootstrapServers);
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, LongSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, OrderJsonSerializer.class);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);
        configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 100);
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        applyKafkaSecurityProps(configProps, env);

        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean
    public TaskExecutor taskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(5);
        executor.setMaxPoolSize(5);
        executor.setThreadNamePrefix("kafkaSender-");
        executor.initialize();
        return executor;
    }

    @Bean
    public KafkaTemplate<Long, Order> kafkaTemplate(ProducerFactory<Long, Order> producerFactory) {
        log.info("Configuring kafka template");
        return new KafkaTemplate<>(producerFactory);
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