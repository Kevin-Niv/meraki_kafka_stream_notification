package com.meraki.merakistreamnotification.config;

import org.apache.camel.component.kafka.KafkaComponent;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.topics.stmt-topic}")
    private String ftTopic;

    @Value("${spring.kafka.bootstrap.servers}")
    private String kafkaBootstrapServers;
    @Value("${spring.kafka.testconsumer.group-id}")
    private String groupId;
    @Value("${spring.kafka.testconsumer.auto-offset-reset}")
    private String autoOffsetReset;
    @Value("${spring.kafka.testconsumer.enable-auto-commit:false}")  // Default to false if not set
    private boolean enableAutoCommit;
    @Value("${spring.kafka.consumer.max-poll-records:500}")  // Default to 500 if not set
    private int maxPollRecords;
    @Value("${spring.kafka.testconsumer.key-deserializer}")  // Default to 500 if not set
    private String keyDeserializer;
    @Value("${spring.kafka.testconsumer.value-deserializer}")  // Default to 500 if not set
    private String valueDeserializer;
/*    @Value("${spring.kafka.testadmin.security.protocol}")  // Default to 500 if not set
    private String securityProtocol;*/
    @Value("${spring.kafka.consumer.properties.fetch.max.wait.ms:500}")  // Default to 500 if not set
    private int fetchMaxWaitMs;


    @Bean
    public KafkaComponent kafkaComponent() {
        KafkaComponent kafkaComponent = new KafkaComponent();
        //kafkaComponent.getConfiguration().setBrokers(bootstrapServers);
        //kafkaComponent.getConfiguration().setAdditionalProperties(consumerProps());
        kafkaComponent.getConfiguration().setBrokers(kafkaBootstrapServers); // this exists on all versions
        return kafkaComponent;
    }
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler());
        factory.getContainerProperties().setPollTimeout(fetchMaxWaitMs); // Set poll timeout
        return factory;
    }

    @Bean
    public CommonErrorHandler errorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(1000L, 3L));
    }

    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerProps());
    }

    private Map<String, Object> consumerProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, keyDeserializer);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, enableAutoCommit); // Enable auto-commit
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords); // Set max poll records
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "kafkaClient-fms-consumer"+ UUID.randomUUID());
        //props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, trustStoreLocation);
        //props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, trustStorePassword);
        //props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,securityProtocol);
        //props.put(SaslConfigs.SASL_MECHANISM, mechanism);
        //props.put(SaslConfigs.SASL_JAAS_CONFIG, String.format("%s required username=\"%s\" password=\"%s\";",
        //        jaasLoginModule, jaasUsername, jaasPassword));
        return props;
    }

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        return new DefaultKafkaProducerFactory<>(senderProps());
    }

    private Map<String, Object> senderProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafkaClient-producer");
        //props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, trustStoreLocation);
        //props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, trustStorePassword);
        //props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);
        //props.put(SaslConfigs.SASL_MECHANISM, mechanism);
        //props.put(SaslConfigs.SASL_JAAS_CONFIG, String.format("%s required username=\"%s\" password=\"%s\";",
        //        jaasLoginModule, jaasUsername, jaasPassword));
        return props;
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}