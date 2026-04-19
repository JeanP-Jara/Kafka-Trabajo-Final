package com.kafka.producer.controller;

import com.kafka.producer.model.PaymentRequest;
import com.kafka.producer.service.PaymentProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentProducer paymentProducer;

    @PostMapping("/payments")
    public ResponseEntity<String> processPayment(@Validated @RequestBody PaymentRequest payment) {
        paymentProducer.sendPayment(payment);
        return ResponseEntity.accepted().body("Pago aceptado para la tarjeta: " + payment.getCard_id());
    }
}
