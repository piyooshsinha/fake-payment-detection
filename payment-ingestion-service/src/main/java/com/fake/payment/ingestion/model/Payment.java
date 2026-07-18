package com.fake.payment.ingestion.model;

import lombok.Data;

@Data
public class Payment {
    private String transactionId;
    private String accountId;
    private double amount;
    private String currency;
    private String ipAddress;
    private long timestamp;
}
