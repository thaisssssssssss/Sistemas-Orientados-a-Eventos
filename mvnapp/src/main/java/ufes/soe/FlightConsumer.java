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
    private static final float DESCENT_ALTITUDE_THRESHOLD_METERS = 3048f; // 10000 feet
    private static final String GROUP_ID = "group-complex-alert";
    private static final String TOPIC = "flight-complex-topic";

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092,localhost:9094,localhost:9096");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, FlightDeserializer.class.getName());

        // Start from beginning if no offset is committed
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, Flight> consumer = new KafkaConsumer<>(props);

        consumer.subscribe(Collections.singletonList(TOPIC));

        try {
            while (true) {
                ConsumerRecords<String, Flight> records = consumer.poll(Duration.ofMillis(100));

                List<Flight> flights = new ArrayList<>();
                records.forEach(record -> flights.add(record.value()));

                flights.stream()
                        .filter(flight ->
                                flight.getGeoAltitude() < DESCENT_ALTITUDE_THRESHOLD_METERS && flight.getVerticalRate() < 0)
                        .forEach(flight ->
                                System.out.println("NOTIFICACAO: Aviao " + flight.getIcao24()
                                        + " iniciando processo de descida."
                                        + " Altitude: " + flight.getGeoAltitude() + " m"
                                        + " | Vertical rate: " + flight.getVerticalRate() + " m/s"));
//                for (ConsumerRecord<String, Flight> record : records) {
//                    Flight flight = record.value();
//
//                    if (flight.getGeoAltitude() < DESCENT_ALTITUDE_THRESHOLD_METERS
//                            && flight.getVerticalRate() < 0) {
//                        System.out.println("NOTIFICACAO: Aviao " + flight.getIcao24()
//                                + " iniciando processo de descida."
//                                + " Altitude: " + flight.getGeoAltitude() + " m"
//                                + " | Vertical rate: " + flight.getVerticalRate() + " m/s");
//                    }
//                }
            }
        } catch (Exception e) {
            System.err.println("Erro no consumidor: " + e.getMessage());
        } finally {
            consumer.close();
        }
    }
}
