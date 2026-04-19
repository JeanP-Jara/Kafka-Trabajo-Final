package com.kafka.producer.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PaymentRequest {

    @NotNull
    private Long timestamp;

    @NotBlank
    private String card_id;

    @NotNull
    private Double amount;

    @NotBlank
    @Pattern(regexp = "^[AC]$", message = "Type debe ser A (Abono) o C (Consumo)")
    private String type;
}
