package com.yuvraj;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;


public class ProducerDemo {

    private static final Logger log=LoggerFactory.getLogger(ProducerDemo.class.getSimpleName());
    public static void main(String[] args) {
        log.info("Hello from ProducerDemo");
         //create producer properties
        Properties properties=new Properties();
        // to connect to local host Kafka cluster
//        properties.setProperty("bootstrap.servers","localhost:9092");
        // to connect to secure remote Kafka cluster
        properties.setProperty("bootstrap.servers","<CLUSTER_BOOTSTRAP_SERVER>"); // put actual server
        properties.setProperty("security.protocol","SASL_SSL");
        properties.setProperty("sasl.jaas.config","org.apache.kafka.common.security.plain.PlainLoginModule required username=\"<API_KEY>\" password=\"<API_SECRET>\";"); // put actual key and secret
        properties.setProperty("sasl.mechanism","PLAIN");
        // producer config properties
        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer",StringSerializer.class.getName());
        // create the producer
        KafkaProducer<String,String> producer=new KafkaProducer<>(properties);

        // create kafka record
        ProducerRecord<String,String> record=new ProducerRecord<>("first_topic","hello world");
        // send data
        producer.send(record);
        // flush and close the producer
        producer.flush(); // to tell producer to send all data and block until done -- synchronous
        producer.close();
    }
}
