package ufes.soe;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

public class FlightSerializer implements Serializer<Flight> {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
    }

    @Override
    public byte[] serialize(String topico, Flight dados) {
        try {
            if (dados == null) {
                return null;
            }
            return objectMapper.writeValueAsBytes(dados);
        } catch (Exception e) {
            throw new RuntimeException("Erro ao serializar voo", e);
        }
    }

    @Override
    public void close() {
    }
}