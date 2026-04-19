package com.kafka.streams.service;

import com.kafka.streams.model.PaymentRequest;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import lombok.extern.log4j.Log4j2;
//import java.util.Collections;

@Log4j2
@Component
public class PaymentTopology {

    public static final String STORE_NAME = "payment-balances-store";

    @Autowired
    void streams(StreamsBuilder streamsBuilder) {
        JsonSerde<PaymentRequest> paymentSerde = new JsonSerde<>(PaymentRequest.class);
        paymentSerde.configure(java.util.Map.of("spring.json.trusted.packages", "*", "spring.json.use.type.headers", false), false);

        KStream<String, PaymentRequest> stream = streamsBuilder.stream("payments", 
                Consumed.with(Serdes.String(), paymentSerde));
        
        stream.print(Printed.<String, PaymentRequest>toSysOut().withLabel("payments"));

        aggregation(stream, paymentSerde);
    }

    private void aggregation(KStream<String, PaymentRequest> stream, JsonSerde<PaymentRequest> paymentSerde) {
        KTable<String, Double> paymentTable = stream
                .groupByKey(Grouped.with(Serdes.String(), paymentSerde))
                .aggregate(
                        () -> 0.0,
                        (key, value, aggregate) -> {
                            if ("A".equalsIgnoreCase(value.getType())) {
                                return aggregate + value.getAmount();
                            } else if ("C".equalsIgnoreCase(value.getType())) {
                                return aggregate - value.getAmount();
                            }
                            return aggregate; 
                        },
                        Materialized.<String, Double, KeyValueStore<Bytes, byte[]>>as(STORE_NAME)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Double())
                );
        
        paymentTable.toStream()
            .print(Printed.<String, Double>toSysOut().withLabel("payments_balances"));
    }
}
