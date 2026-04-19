package com.kafka.producer.service;

import com.kafka.producer.model.PaymentRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentProducer {

    private final KafkaTemplate<String, PaymentRequest> kafkaTemplate;
    private static final String TOPIC = "payments";

    public void sendPayment(PaymentRequest payment) {
        kafkaTemplate.send(TOPIC, payment.getCard_id(), payment);
        log.info("Pago enviado al tópico {}: {}", TOPIC, payment);
    }
}
