/*
package com.meraki.merakistreamnotification.config;

import jakarta.jms.ConnectionFactory;
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory;
import org.apache.camel.component.jms.JmsComponent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jms.core.JmsTemplate;

@Configuration
public class JmsConfig {
    @Bean
    public ConnectionFactory jmsConnectionFactory(
            @Value("${alerts.amq.broker-url}")
            String brokerUrl,
            @Value("${alerts.amq.username}")
            String username,
            @Value("${alerts.amq.password}")
            String password) {
        return new ActiveMQConnectionFactory(brokerUrl, username, password);
    }

    @Bean
    public JmsTemplate jmsTemplate(ConnectionFactory cf) {
        return new JmsTemplate(cf);
    }
}

*/
