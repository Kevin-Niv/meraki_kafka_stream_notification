package com.meraki.merakistreamnotification.domain;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
@Entity
@Table(name = "Subscriber_Table")
public class SubscriberRecord {

    @Id
    private String id;

    private String smsEmailAlert;

    private String allAccounts; // YES/NO

    private String accountNumber; // delimited list when ALL=YES

    private String transType;

    private String email;
    private String smsTriggerAmt;

    private String mobileNumber;

    private String waiveCharge;

    private String chargeCode;

    private String subscriberStatus;
}
