package com.kafka.streams.controller;

import com.kafka.streams.service.PaymentTopology;
import com.kafka.streams.model.PaymentResponse;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class PaymentStreamController {

    private final StreamsBuilderFactoryBean factoryBean;

    @GetMapping("/search")
    public ResponseEntity<?> getAllBalances() {
        KafkaStreams kafkaStreams = factoryBean.getKafkaStreams();
        
        if (kafkaStreams == null) {
            return ResponseEntity.status(503).body("Kafka Streams (null) - aún no inicializa.");
        }
        if (kafkaStreams.state() != KafkaStreams.State.RUNNING) {
            return ResponseEntity.status(503).body("El Stream no está listo. Estado actual: " + kafkaStreams.state());
        }

        ReadOnlyKeyValueStore<String, Double> store = kafkaStreams.store(
                StoreQueryParameters.fromNameAndType(PaymentTopology.STORE_NAME, QueryableStoreTypes.keyValueStore())
        );

        List<PaymentResponse> results = new ArrayList<>();
        store.all().forEachRemaining(keyValue -> {
            results.add(new PaymentResponse(keyValue.key, keyValue.value));
        });

        return ResponseEntity.ok(results);
    }
}
