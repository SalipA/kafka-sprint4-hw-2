package ru.practicum.kafka_sprint_1.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaConfiguration {

    @Value("${KAFKA_BOOTSTRAP_SERVER}")
    protected String kafkaBootStrapServer;

    @Value("${TOPIC_1}")
    protected String topic1;

    @Value("${TOPIC_2}")
    protected String topic2;

    @Value("${KAFKA_SSL_TRUSTSTORE_LOCATION}")
    protected String sslTruststoreLocation;

    @Value("${KAFKA_SSL_KEYSTORE_LOCATION}")
    protected String sslKeyStoreLocation;

    @Value("${KAFKA_SSL_TRUSTSTORE_PASSWORD}")
    protected String sslTrustStorePassword;

    @Value("${KAFKA_SSL_KEYSTORE_PASSWORD}")
    protected String sslKeystorePassword;

    @Value("${KAFKA_SSL_KEY_PASSWORD}")
    protected String sslKeyPassword;

    @Value("${KAFKA_SECURITY_PROTOCOL}")
    protected String securutyProtocol;

    public String getKafkaBootStrapServer() {
        return kafkaBootStrapServer;
    }

    public String getTopic1() {
        return topic1;
    }

    public String getTopic2() {
        return topic2;
    }

    public String getSslTruststoreLocation() {
        return sslTruststoreLocation;
    }

    public String getSslKeystoreLocation(){
        return sslKeyStoreLocation;
    }

    public String getSslTruststorePassword(){
        return sslTrustStorePassword;
    }

    public String getSslKeystorePassword(){
        return sslKeystorePassword;
    }

    public String getSslKeyPassword(){
        return sslKeyPassword;
    }

    public String getSecurutyProtocol(){
        return securutyProtocol;
    }

}
