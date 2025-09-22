package com.meraki.merakistreamnotification.route;

import com.meraki.merakistreamnotification.service.StatementAlertService;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaComponent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.PropertySource;
import org.springframework.stereotype.Component;

@Component
@PropertySource("classpath:application.yml")
public class KafkaStmtRouteBuilder extends RouteBuilder {

    @Value("${spring.kafka.topics.stmt-topic}")
    private String stmtTopic;

    @Value("${spring.kafka.bootstrap.servers}")
    private String kafkaBootstrapServers;

    @Autowired
    private KafkaComponent kafkaComponent;

    @Autowired
    private StatementAlertService statementAlertService;

    @Override
    public void configure() {
        // Mirror your pattern: add Kafka component, then use URI with ?brokers=
        getContext().addComponent("kafka", kafkaComponent);
        String kafkaStmtEndpoint = "kafka:" + stmtTopic + "?brokers=" + kafkaBootstrapServers;

        from(kafkaStmtEndpoint)
                .routeId("stmt-alerts-intake")
                .process(exchange -> {
                    String msg = exchange.getIn().getBody(String.class);
                    log.info("Received message: " + msg);
                    statementAlertService.processStmtData(msg)
                            .doOnSuccess(unused -> log.info("Processed STMT message from topic {}", stmtTopic))
                            .doOnError(err -> log.error("Error processing STMT message from topic {}: {}", stmtTopic, msg, err))
                            .subscribe();
                });
    }
}
