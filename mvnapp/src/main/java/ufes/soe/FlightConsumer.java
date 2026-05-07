package ufes.soe;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class FlightConsumer {

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "grupo-teste");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, FlightDeserializer.class.getName());

        // Start from beginning if no offset is committed
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, Flight> consumer = new KafkaConsumer<>(props);

        String topic = "flight-raw-topic";
        consumer.subscribe(Collections.singletonList(topic));

        try {
            while (true) {
                ConsumerRecords<String, Flight> records = consumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, Flight> record : records) {
                    Flight flight = record.value();

                    System.out.println("Altitude: " + flight.getGeoAltitude());
                    System.out.println("Last contact: " + flight.getLastContact());
                    System.out.println("Pais de origem: " + flight.getOriginCountry());
                }
            }
        } catch (Exception e) {
            System.err.println("Erro no consumidor: " + e.getMessage());
        } finally {
            consumer.close();
        }
    }
}