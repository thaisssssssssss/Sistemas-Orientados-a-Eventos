package ufes.soe;

import java.io.IOException;
import java.util.Properties;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import com.fasterxml.jackson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

import okhttp3.*;

public class FlightProducer {

    public static void main(String[] args) throws Exception {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, FlightSerializer.class.getName());

        KafkaProducer<String, Flight> producer = new KafkaProducer<>(props);

        String topic = "flight-raw-topic";

        try {
            OkHttpClient client = new OkHttpClient();

            Request request = new Request.Builder()
                    .url("https://opensky-network.org/api/states/all")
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
                        String icao24 = flightNode.get(0).asText();
                        String callsign = flightNode.get(1).asText();
                        String originCountry = flightNode.get(2).asText();
                        int timePosition = flightNode.get(3).asInt();
                        int lastContact = flightNode.get(4).asInt();
                        float longitude = flightNode.get(5).floatValue();
                        float latitude = flightNode.get(6).floatValue();
                        float baroAltitude = flightNode.get(7).floatValue();
                        boolean onGround = flightNode.get(8).asBoolean();
                        float velocity = flightNode.get(9).floatValue();
                        float trueTrack = flightNode.get(10).floatValue();
                        float verticalRate = flightNode.get(11).floatValue();

                        int[] sensors = new int[0];
                        JsonNode sensorsNode = flightNode.get(12);
                        sensors = new int[sensorsNode.size()];
                        for (int i = 0; i < sensorsNode.size(); i++) {
                            sensors[i] = sensorsNode.get(i).asInt();
                        }

                        float geoAltitude = flightNode.get(13).floatValue();
                        String sqawk = flightNode.get(14).asText();
                        boolean spi = flightNode.get(15).asBoolean();
                        int positionSource = flightNode.get(16).asInt();
                        int category = flightNode.get(17).asInt();

                        Flight flight = new Flight(icao24, callsign, originCountry, timePosition, lastContact,
                                longitude, latitude, baroAltitude, onGround, velocity, trueTrack, verticalRate, sensors,
                                geoAltitude, sqawk, spi, positionSource, category);

                        ProducerRecord<String, Flight> record = new ProducerRecord<>(topic, icao24, flight);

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
}