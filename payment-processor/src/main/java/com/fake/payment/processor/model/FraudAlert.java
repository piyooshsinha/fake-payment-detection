package com.fake.payment.processor.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.sql.Timestamp;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class FraudAlert {
    private String accountId;
    private String alertReason;
    private double triggerValue;
    private Timestamp createdAt;
}
