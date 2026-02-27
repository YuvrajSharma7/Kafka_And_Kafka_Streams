package com.yuvraj;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;


public class ProducerDemoWithKeys {

    private static final Logger log=LoggerFactory.getLogger(ProducerDemoWithKeys.class.getSimpleName());
    public static void main(String[] args) {
        log.info("Hello from ProducerDemoWithKeys");
        //create producer properties
        KafkaProducer<String, String> producer = getStringStringKafkaProducer();

        for (int j = 0; j < 10; j++) {
        for (int i = 0; i < 20; i++) {

            // create kafka record
            ProducerRecord<String, String> record = new ProducerRecord<>("first_topic","key_"+i, "hello world " + i);
            // send data
            producer.send(record, (metadata, exception) -> {
                // executes every time a record is successfully sent or an exception is thrown
                if (exception == null) {
                    // the record was successfully sent
                    log.info( "Key: " + record.key() + "| Partition: " + metadata.partition() + "\n" +
                            "Offset: " + metadata.offset() + "\n" +
                            "Timestamp: " + metadata.timestamp());
                } else {
                    log.error("Error while producing", exception);
                }
            });
        }
    }
        // flush and close the producer
        producer.flush(); // to tell producer to send all data and block until done -- synchronous
        producer.close();
    }

    private static KafkaProducer<String, String> getStringStringKafkaProducer() {
        Properties properties = new Properties();
        // to connect to local host Kafka cluster
//        properties.setProperty("bootstrap.servers","localhost:9092");
        // to connect to secure remote Kafka cluster
        properties.setProperty("bootstrap.servers", "<CLUSTER_BOOTSTRAP_SERVER>"); // put actual server
        properties.setProperty("security.protocol", "SASL_SSL");
        properties.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"<API_KEY>\" password=\"<API_SECRET>\";"); // put actual key and secret
        properties.setProperty("sasl.mechanism", "PLAIN");

        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer", StringSerializer.class.getName());

        // create the producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);
        return producer;
    }
}
