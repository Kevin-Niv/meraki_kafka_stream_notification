package com.meraki.merakistreamnotification.domain;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.*;

import java.math.BigDecimal;
import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public class NotificationPayload {
    private String customerNo;
    private String smsEmailAlert;
    private String allAccounts;
    private List<String> accountNumber;
    private String transType;
    private String email;
    private String smsTriggerAmt;
    private String mobileNumber;
    private String waiveCharge;
    private String chargeCode;
    private String subscriberStatus;
    private Transaction transaction;

    @Data
    @Builder
    public static class Transaction {
        private BigDecimal amount;    // from STMT amount (FCY/LCY as you choose)
    }
}
