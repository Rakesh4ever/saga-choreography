package com.kumar.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import static com.kumar.common.KafkaConfigProperties.MOVIE_BOOKING_EVENTS_TOPIC;

@Configuration
@Profile("!prod")
public class KafkaConfig {


    @Bean
    public NewTopic createTransactionTopic() {
        return new NewTopic(MOVIE_BOOKING_EVENTS_TOPIC, 3, (short) 1);
    }


}