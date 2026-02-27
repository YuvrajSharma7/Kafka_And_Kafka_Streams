package com.yuvraj;


import com.launchdarkly.eventsource.EventHandler;
import com.launchdarkly.eventsource.MessageEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class WikimediaChangeHandler implements EventHandler {

    private final Logger log= LoggerFactory.getLogger(WikimediaChangeHandler.class);
    KafkaProducer<String,String> producer;
    String topic;
    public WikimediaChangeHandler(KafkaProducer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    @Override
    public void onOpen() throws Exception {
        // called when the connection is opened
        log.info("Connection opened");
    }

    @Override
    public void onClosed() throws Exception {
        producer.close(); // close the producer when the stream connection is closed
        log.info("Connection closed");
    }

    @Override
    public void onMessage(String s, MessageEvent messageEvent) throws Exception {
        // stream has received a new message coming through the http stream
        log.info("Message received: "+messageEvent.getData());
        // send the message to Kafka topic asynchronously
        producer.send(new ProducerRecord<>(topic,messageEvent.getData()));
    }

    @Override
    public void onComment(String s) throws Exception {
        // called when a comment is received from the stream
    }

    @Override
    public void onError(Throwable throwable) {
        log.error("Error in stream reading",throwable);
    }
}
