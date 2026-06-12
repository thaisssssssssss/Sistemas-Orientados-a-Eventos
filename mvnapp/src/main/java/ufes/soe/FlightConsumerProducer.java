package ufes.soe;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class FlightConsumerProducer {
    private static final long LAST_CONTACT_THRESHOLD_SECONDS = 60; // 1 min
    private static final float ALTITUDE_THRESHOLD_METERS = 12800f; // 42000 feet
    private static final float VELOCITY_THRESHOLD = 250f; // 900km/h
    private static final float DESCENT_ALTITUDE_THRESHOLD_METERS = 3048f; // 10000 feet

    private static final String BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096";
    private static final String GROUP_ID = "group-simple-alert";
    private static final String INPUT_TOPIC = "flight-raw-topic";
    private static final String OUTPUT_TOPIC = "flight-complex-topic";
    private static final int TOPIC_PARTITIONS = 3;
    private static final short TOPIC_REPLICATION_FACTOR = 3;

    public static void main(String[] args) throws Exception {

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, FlightDeserializer.class.getName());

        // Start from beginning if no offset is committed
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, FlightSerializer.class.getName());

        ensureTopic(producerProps, OUTPUT_TOPIC);

        KafkaConsumer<String, Flight> consumer = new KafkaConsumer<>(consumerProps);
        KafkaProducer<String, Flight> producer = new KafkaProducer<>(producerProps);

        //subscription to topic INPUT_TOPIC
        consumer.subscribe(Collections.singletonList(INPUT_TOPIC));

        try {
            while (true) {
                ConsumerRecords<String, Flight> records = consumer.poll(Duration.ofMillis(100));

                List<Flight> flights = new ArrayList<>();
                records.forEach(record -> flights.add(record.value()));

                flights.stream().forEach(flight -> {
                    // for (ConsumerRecord<String, Flight> record : records) {
                    // Flight flight = record.value();

                    // ALERTA DE TEMPO SEM CONTATO
                    long currentTimestamp = Instant.now().getEpochSecond();
                    long secondsSinceLastContact = currentTimestamp - flight.getLastContact();

                    if (secondsSinceLastContact > LAST_CONTACT_THRESHOLD_SECONDS) {
                        System.out.println("Voo " + flight.getIcao24()
                                + " - Tempo desde o ultimo contato: "
                                + secondsSinceLastContact
                                + " segundos. Favor entrar em contato com o piloto");
                    }

                    // ALERTA DE ALTITUDE
                    if (flight.getBaroAltitude() > ALTITUDE_THRESHOLD_METERS) {
                        System.out.println("Voo " + flight.getIcao24()
                                + " - Altitude acima do recomendado: "
                                + flight.getBaroAltitude());
                    }

                    // ALERTA DE VELOCIDADE
                    if (flight.getVelocity() > VELOCITY_THRESHOLD) {
                        System.out.println("Voo " + flight.getIcao24()
                                + " - Velocidade acima do recomendado: "
                                + flight.getVelocity());
                    }

                    // PRODUZ PARA CONSUMIDOR 2
                    boolean shouldForward = flight.getGeoAltitude() < DESCENT_ALTITUDE_THRESHOLD_METERS
                            && flight.getVerticalRate() < 0;

                    if (shouldForward) {
                        ProducerRecord<String, Flight> outputRecord = new ProducerRecord<>(
                                OUTPUT_TOPIC, flight.getIcao24(), flight);
                        producer.send(outputRecord, (metadata, exception) -> {
                            if (exception == null) {
                                System.out.println("Encaminhado para " + OUTPUT_TOPIC
                                        + ": " + flight.getIcao24()
                                        + " | partition=" + metadata.partition()
                                        + " offset=" + metadata.offset());
                            } else {
                                System.err.println("Erro ao encaminhar voo "
                                        + flight.getIcao24() + ": " + exception.getMessage());
                            }
                        });
                    }
                });

//                for (ConsumerRecord<String, Flight> record : records) {
//                    Flight flight = record.value();
//
//                    // ALERTA DE TEMPO SEM CONTATO
//                    long currentTimestamp = Instant.now().getEpochSecond();
//                    long secondsSinceLastContact = currentTimestamp - flight.getLastContact();
//
//                    if (secondsSinceLastContact > LAST_CONTACT_THRESHOLD_SECONDS) {
//                        System.out.println("Voo " + flight.getIcao24()
//                                + " - Tempo desde o ultimo contato: "
//                                + secondsSinceLastContact
//                                + " segundos. Favor entrar em contato com o piloto");
//                    }
//
//                    // ALERTA DE ALTITUDE
//                    if (flight.getBaroAltitude() > ALTITUDE_THRESHOLD_METERS) {
//                        System.out.println("Voo " + flight.getIcao24()
//                                + " - Altitude acima do recomendado: "
//                                + flight.getBaroAltitude());
//                    }
//
//                    // ALERTA DE VELOCIDADE
//                    if (flight.getVelocity() > VELOCITY_THRESHOLD) {
//                        System.out.println("Voo " + flight.getIcao24()
//                                + " - Velocidade acima do recomendado: "
//                                + flight.getVelocity());
//                    }
//
//                    // PRODUZ PARA CONSUMIDOR 2
//                    boolean shouldForward = flight.getGeoAltitude() < DESCENT_ALTITUDE_THRESHOLD_METERS
//                            && flight.getVerticalRate() < 0;
//
//                    if (shouldForward) {
//                        ProducerRecord<String, Flight> outputRecord = new ProducerRecord<>(
//                                OUTPUT_TOPIC, flight.getIcao24(), flight);
//                        producer.send(outputRecord, (metadata, exception) -> {
//                            if (exception == null) {
//                                System.out.println("Encaminhado para " + OUTPUT_TOPIC
//                                        + ": " + flight.getIcao24()
//                                        + " | partition=" + metadata.partition()
//                                        + " offset=" + metadata.offset());
//                            } else {
//                                System.err.println("Erro ao encaminhar voo "
//                                        + flight.getIcao24() + ": " + exception.getMessage());
//                            }
//                        });
//                    }
//                }
            }
        } catch (Exception e) {
            System.err.println("Erro no consumidor: " + e.getMessage());
        } finally {
            producer.close();
            consumer.close();
        }
    }

    private static void ensureTopic(Properties props, String topic) throws Exception {
        try (AdminClient admin = AdminClient.create(props)) {
            try {
                admin.createTopics(Collections.singletonList(
                        new NewTopic(topic, TOPIC_PARTITIONS, TOPIC_REPLICATION_FACTOR))).all().get();
                System.out.println("Topico criado: " + topic + " com " + TOPIC_PARTITIONS + " particoes.");
                return;
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) {
                    throw e;
                }
            }
        }
    }
}
