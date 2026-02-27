package com.yuvraj;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;


public class ConsumerDemo {

    private static final Logger log=LoggerFactory.getLogger(ConsumerDemo.class.getSimpleName());
    public static void main(String[] args) {
        log.info("Hello from ConsumerDemo");
        String groupId="my-java-application";
        String topics="first_topic";

         //create consumer properties
        Properties properties=new Properties();
        // to connect to local host Kafka cluster
//        properties.setProperty("bootstrap.servers","localhost:9092");
        // to connect to secure remote Kafka cluster
        properties.setProperty("bootstrap.servers","<CLUSTER_BOOTSTRAP_SERVER>"); // put actual server
        properties.setProperty("security.protocol","SASL_SSL");
        properties.setProperty("sasl.jaas.config","org.apache.kafka.common.security.plain.PlainLoginModule required username=\"<API_KEY>\" password=\"<API_SECRET>\";"); // put actual key and secret
        properties.setProperty("sasl.mechanism","PLAIN");
        // consumer config properties
        properties.setProperty("key.deserializer", StringDeserializer.class.getName());
        properties.setProperty("value.deserializer",StringDeserializer.class.getName());
        properties.setProperty("group.id",groupId);
        properties.setProperty("auto.offset.reset","earliest");
        // create the consumer
        KafkaConsumer<String,String> consumer=new KafkaConsumer<>(properties);

        // subscribe consumer to our topic(s)
        consumer.subscribe(Arrays.asList(topics));

        // poll for data

        while (true){
            log.info("polling");
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));// if records are available, it will return immediately else it will wait for 1 sec

            for(ConsumerRecord<String,String> record: records){
                log.info("Key: "+record.key()+", Value: "+record.value());
                log.info("Partition: "+record.partition()+", Offset: "+record.offset());
            }
        }

    }
}
