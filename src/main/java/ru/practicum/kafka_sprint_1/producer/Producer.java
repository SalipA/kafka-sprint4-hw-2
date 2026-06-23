package ru.practicum.kafka_sprint_1.producer;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.stereotype.Component;
import ru.practicum.kafka_sprint_1.config.ProducerConfiguration;
import ru.practicum.kafka_sprint_1.dto.OrderDto;

import javax.annotation.PostConstruct;
import java.text.MessageFormat;
import java.util.Properties;

import static org.apache.kafka.clients.producer.ProducerConfig.*;

/** Класс - реализация продюсера */
@Component
public class Producer {

    private KafkaProducer<String, OrderDto> producer;
    private final ProducerConfiguration producerConf;

    public Producer(@Autowired ProducerConfiguration producerConf) {
        this.producerConf = producerConf;
    }

    @PostConstruct
    public void initProducer() {
        this.producer = new KafkaProducer<>(getKafkaBrokerProperties());
    }

    private Properties getKafkaBrokerProperties() {
        Properties properties = new Properties();
        properties.put(BOOTSTRAP_SERVERS_CONFIG, producerConf.getKafkaBootStrapServer());
        properties.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class.getName());
        properties.put(ACKS_CONFIG, producerConf.getProducerAcks());
        properties.put(RETRIES_CONFIG, producerConf.getProducerRetriesConfig());

        properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, producerConf.getSecurutyProtocol());
        properties.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, producerConf.getSslTruststoreLocation());
        properties.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, producerConf.getSslTruststorePassword());
        properties.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, producerConf.getSslKeystoreLocation());
        properties.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, producerConf.getSslKeystorePassword());
        properties.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, producerConf.getSslKeyPassword());
        return properties;
    }

    public ProducerRecord<String, OrderDto> generateRecord1(String clientId, OrderDto orderDto) {
        return new ProducerRecord<>(producerConf.getTopic1(), clientId, orderDto);
    }

    public ProducerRecord<String, OrderDto> generateRecord2(String clientId, OrderDto orderDto) {
        return new ProducerRecord<>(producerConf.getTopic2(), clientId, orderDto);
    }

    public void sendRecord(ProducerRecord<String, OrderDto> record) {
        System.out.println(
            MessageFormat.format("Producer send record. Key: {0}. Value: {1}", record.key(), record.value()));
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                if (exception instanceof AuthorizationException) {
                    System.err.println("Authorization failed! Check Kafka ACLs: " + exception.getMessage());
                    reconnectProducer();
                } else {
                    System.err.println("Error sending record: " + exception.getMessage());
                }
            } else {
                System.out.println("Record sent successfully. Metadata: " + metadata);
            }
        });
    }

    private void reconnectProducer() {
        System.out.println("Attempting to reconnect producer...");
        try {
            producer.close();
            initProducer();
        } catch (Exception e) {
            System.err.println("Error reconnecting producer: " + e.getMessage());
        }
    }
}
