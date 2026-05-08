package ufes.soe;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreatePartitionsResult;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringSerializer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;

public class FlightProducer {
    private static final String BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096";
    private static final String TOPIC = "flight-raw-topic";
    private static final int TOPIC_PARTITIONS = 3;
    private static final short TOPIC_REPLICATION_FACTOR = 3;

    public static void main(String[] args) throws Exception {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);

        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, FlightSerializer.class.getName());

        ensureTopic(props, TOPIC);

        KafkaProducer<String, Flight> producer = new KafkaProducer<>(props);

        try {
            OkHttpClient client = new OkHttpClient();
            Request request = new Request.Builder()
                    .url("https://opensky-network.org/api/states/all")
                    // .header("lhrscopel", "Trabalhosoe1")
                    .build();

            try (Response response = client.newCall(request).execute()) {
                if (!response.isSuccessful())
                    throw new IOException("Unexpected error" + response);

                String json = response.body().string();

                ObjectMapper mapper = new ObjectMapper();
                JsonNode rootNode = mapper.readTree(json);
                JsonNode statesArray = rootNode.get("states");

                if (statesArray != null) {
                    System.out.print("Processing and sending flights info to Kafka");

                    for (JsonNode flightNode : statesArray) {

                        String icao24 = !flightNode.get(0).isNull() ? flightNode.get(0).asText() : "";
                        String callsign = !flightNode.get(1).isNull() ? flightNode.get(1).asText() : "";
                        String originCountry = !flightNode.get(2).isNull() ? flightNode.get(2).asText() : "";
                        int timePosition = !flightNode.get(3).isNull() ? flightNode.get(3).asInt() : 0;
                        int lastContact = !flightNode.get(4).isNull() ? flightNode.get(4).asInt() : 0;
                        float longitude = !flightNode.get(5).isNull() ? flightNode.get(5).floatValue() : 0f;
                        float latitude = !flightNode.get(6).isNull() ? flightNode.get(6).floatValue() : 0f;
                        float baroAltitude = !flightNode.get(7).isNull() ? flightNode.get(7).floatValue() : 0f;
                        boolean onGround = !flightNode.get(8).isNull() && flightNode.get(8).asBoolean();
                        float velocity = !flightNode.get(9).isNull() ? flightNode.get(9).floatValue() : 0f;
                        float trueTrack = !flightNode.get(10).isNull() ? flightNode.get(10).floatValue() : 0f;
                        float verticalRate = !flightNode.get(11).isNull() ? flightNode.get(11).floatValue() : 0f;

                        int[] sensors = new int[0];
                        JsonNode sensorsNode = flightNode.get(12);
                        if (sensorsNode != null && !sensorsNode.isNull() && sensorsNode.isArray()) {
                            sensors = new int[sensorsNode.size()];
                            for (int i = 0; i < sensorsNode.size(); i++) {
                                sensors[i] = sensorsNode.get(i).asInt();
                            }
                        }

                        float geoAltitude = !flightNode.get(13).isNull() ? flightNode.get(13).floatValue() : 0f;
                        String sqawk = !flightNode.get(14).isNull() ? flightNode.get(14).asText() : "";
                        boolean spi = !flightNode.get(15).isNull() && flightNode.get(15).asBoolean();
                        int positionSource = !flightNode.get(16).isNull() ? flightNode.get(16).asInt() : 0;
                        int category = flightNode.size() > 17 && !flightNode.get(17).isNull()
                                ? flightNode.get(17).asInt()
                                : 0;

                        Flight flight = new Flight(icao24, callsign, originCountry, timePosition, lastContact,
                                longitude, latitude, baroAltitude, onGround, velocity, trueTrack, verticalRate, sensors,
                                geoAltitude, sqawk, spi, positionSource, category);

                        ProducerRecord<String, Flight> record = new ProducerRecord<>(TOPIC, icao24, flight);

                        producer.send(record, (metadata, exception) -> {
                            if (exception == null) {
                                System.out.println("Sent: " + flight.getIcao24() +
                                        " | partition=" + metadata.partition() +
                                        " offset=" + metadata.offset());
                            } else {
                                System.out.println("Error sending flight:" + flight.getIcao24());
                                ;
                            }
                        });

                    }
                }

            }

        } finally {
            producer.close();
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

            TopicDescription description = admin.describeTopics(Collections.singletonList(topic))
                    .allTopicNames()
                    .get()
                    .get(topic);

            if (description.partitions().size() < TOPIC_PARTITIONS) {
                CreatePartitionsResult result = admin.createPartitions(Map.of(
                        topic, NewPartitions.increaseTo(TOPIC_PARTITIONS)));
                result.all().get();
                System.out.println("Topico " + topic + " aumentado para " + TOPIC_PARTITIONS + " particoes.");
            }
        }
    }
}
