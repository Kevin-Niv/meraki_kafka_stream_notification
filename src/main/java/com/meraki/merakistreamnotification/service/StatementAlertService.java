package com.meraki.merakistreamnotification.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.meraki.merakistreamnotification.config.TableMapperProperties;
import com.meraki.merakistreamnotification.domain.NotificationPayload;
import com.meraki.merakistreamnotification.domain.SubscriberRecord;
import com.meraki.merakistreamnotification.repo.SubscriberRecordRepository;
import com.meraki.merakistreamnotification.util.Jsons;
import com.meraki.merakistreamnotification.extractor.ExtractMapper;
import com.meraki.merakistreamnotification.extractor.ExtractMapperConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.math.BigDecimal;
import java.util.*;
@Slf4j
@Service
@RequiredArgsConstructor
public class StatementAlertService {

    private final SubscriberRecordRepository repo;
    private final ObjectMapper M = new ObjectMapper();

    private final ExtractMapper extractMapper;   // <-- inject the bean
    private final TableMapperProperties t24Props;            // <-- reads t24.mapper-file from application.yml

    public Mono<Void> processStmtData(String kafkaMessage) {
        return Mono.fromCallable(() -> extractFields(kafkaMessage))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(fields -> {
                    if (fields.isEmpty()) return Mono.empty();

                    String customerNo = first(fields, "customerID", "CUSTOMER_NO", "CUSTOMERID");
                    String accountNo  = first(fields, "accountNumber", "ACCOUNT_NO", "ACCOUNT");
                    String currency   = first(fields, "currency", "CURRENCY");
                    String transType  = first(fields, "txnCode", "TRANS_TYPE", "TR_TYPE");
                    String company    = first(fields, "companyCode", "COMPANY", "COMPANY_ID");
                    BigDecimal amount = toAmount(first(fields, "amountFcy", "amountLcy", "AMOUNT"));

                    if (StringUtils.isBlank(customerNo)) {
                        log.warn("Missing customerNo; skipping");
                        return Mono.empty();
                    }

                    return Mono.fromCallable(() -> repo.findById(customerNo).orElse(null))
                            .subscribeOn(Schedulers.boundedElastic())
                            .flatMap(sub -> {
                                log.info("Processing stmt data for customerNo {}", customerNo);
                                if (sub == null) {
                                    log.info("No Subscriber_Table record for {}; skipping", customerNo);
                                    return Mono.empty();
                                }

                                NotificationPayload payload = buildPayload(sub, customerNo, accountNo, amount);

                                try {
                                    String pretty = M.writerWithDefaultPrettyPrinter().writeValueAsString(payload);
                                    log.info("[LOCAL TEST] Payload that would be sent to MQ:\n{}", pretty);
                                } catch (Exception e) {
                                    log.info("[LOCAL TEST] Payload (compact): {}", Jsons.toJson(M, payload));
                                }

                                return Mono.empty();
                            });
                });
    }

    private Map<String, String> extractFields(String kafkaMessage) {
        final String mapperFile = t24Props.singleMapperFile();
        if (StringUtils.isBlank(mapperFile)) {
            throw new IllegalStateException("Missing property: t24.mapper-file");
        }

        // load mappings once per file (ExtractMapper internally caches by file name)
        extractMapper.loadFieldMappings(mapperFile);

        String xml = null;
        try { xml = ExtractMapperConfig.extractXmlRecord(kafkaMessage); } catch (Exception ignore) {}
        if (StringUtils.isBlank(xml) && kafkaMessage != null
                && kafkaMessage.contains("<row") && kafkaMessage.contains("</row>")) {
            xml = kafkaMessage;
        }
        if (StringUtils.isBlank(xml)) return Collections.emptyMap();

        return extractMapper.extractValues(mapperFile, xml);
    }

    private static String first(Map<String,String> m, String... keys) {
        for (String k : keys) { String v = m.get(k); if (StringUtils.isNotBlank(v)) return v; }
        return null;
    }
    private static BigDecimal toAmount(String s) {
        if (StringUtils.isBlank(s)) return null;
        try { return new BigDecimal(s.replace(",", "").trim()); } catch (Exception e) { return null; }
    }
    private static List<String> splitAccounts(String raw) {
        if (StringUtils.isBlank(raw)) return List.of();
        return Arrays.stream(raw.split("[\\^|,\\s]+")).map(String::trim).filter(StringUtils::isNotBlank).toList();
    }

    private NotificationPayload buildPayload(SubscriberRecord sub, String customerNo, String accountNo, BigDecimal amount) {
        List<String> accounts;
        if ("YES".equalsIgnoreCase(nz(sub.getAllAccounts()))) {
            accounts = splitAccounts(sub.getAccountNumber());
        } else {
            accounts = (accountNo == null || accountNo.isBlank())
                    ? List.of()
                    : List.of(accountNo);
        }

        return NotificationPayload.builder()
                .customerNo(customerNo)
                .smsEmailAlert(nz(sub.getSmsEmailAlert()))
                .allAccounts(nz(sub.getAllAccounts()))
                .accountNumber(accounts)
                .transType(sub.getTransType())
                .email(nz(sub.getEmail()))
                .smsTriggerAmt(nz(sub.getSmsTriggerAmt()))
                .mobileNumber(nz(sub.getMobileNumber()))
                .waiveCharge(sub.getWaiveCharge())
                .chargeCode(nz(sub.getChargeCode()))
                .subscriberStatus(nz(sub.getSubscriberStatus()))
                .transaction(NotificationPayload.Transaction.builder()
                        .amount(amount)
                        .build())
                .build();
    }

    private static String nz(String s) { return s == null ? "" : s; }
}

/*
@Slf4j
@Service
@RequiredArgsConstructor
public class StatementAlertService {

    private final TableMapperProperties mapperProps;   // <- injected config (no default)
    private final SubscriberRecordRepository repo;
    private final JmsTemplate jmsTemplate;
    private final ObjectMapper M = new ObjectMapper();

    @Value("${alerts.amq.queue-out:ALERTS.OUT}")
    private String queueOut;

    @Value("${alerts.require-subscriber:true}")
    private boolean requireSubscriber;

    *//** Overload that allows an explicit mapper header (may be null). *//*
    public Mono<Void> processStmtData(String kafkaMessage, String mapperHeader) {
        return Mono.fromCallable(() -> extractFields(kafkaMessage, mapperHeader))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(fields -> {
                    if (fields.isEmpty()) return Mono.empty();

                    String customerNo = first(fields, "customerID", "CUSTOMER_NO", "CUSTOMERID");
                    String accountNo  = first(fields, "accountNumber", "ACCOUNT_NO", "ACCOUNT");
                    String currency   = first(fields, "currency", "CURRENCY");
                    String transType  = first(fields, "txnCode", "TRANS_TYPE", "TR_TYPE");
                    String company    = first(fields, "companyCode", "COMPANY", "COMPANY_ID");
                    BigDecimal amount = toAmount(first(fields, "amountFcy", "amountLcy", "AMOUNT"));

                    if (StringUtils.isBlank(customerNo)) {
                        log.warn("Missing customerNo; skipping");
                        return Mono.empty();
                    }

                    return Mono.fromCallable(() -> repo.findById(customerNo).orElse(null))
                            .subscribeOn(Schedulers.boundedElastic())
                            .flatMap(sub -> {
                                if (requireSubscriber && sub == null) {
                                    log.info("No Subscriber_Table record for {}; skipping", customerNo);
                                    return Mono.empty();
                                }
                                var payload = buildPayload(sub, customerNo, accountNo, amount, currency, transType, company);
                                jmsTemplate.convertAndSend(queueOut, Jsons.toJson(M, payload));
                                log.info("Sent alert to {} for customer {} accounts {}", queueOut, payload.getCustomerNo(), payload.getAccounts());
                                return Mono.empty();
                            });
                });
    }

    *//** Convenience for routes that don’t pass a header. *//*
    public Mono<Void> processStmtData(String kafkaMessage) {
        return processStmtData(kafkaMessage, null);
    }

    *//** Strict resolver: NO defaults. If nothing resolves, return empty map to skip processing. *//*
    private Map<String,String> extractFields(String kafkaMessage, String mapperHeader) {
        // 1) Resolve mapper strictly
        String mapperFile = resolveMapperStrict(kafkaMessage, mapperHeader);
        if (mapperFile == null) {
            log.error("No mapper resolved (table-mappers and header both absent). Skipping message.");
            return Collections.emptyMap();
        }

        // 2) Load mapping and extract
        ExtractMapper.loadFieldMappings(mapperFile);

        String xml = null;
        try {
            xml = ExtractMapperConfig.extractXmlRecord(kafkaMessage); // make this method public in your class
        } catch (Exception ignore) { }
        if (StringUtils.isBlank(xml) && kafkaMessage != null
                && kafkaMessage.contains("<row") && kafkaMessage.contains("</row>")) {
            xml = kafkaMessage;
        }
        if (StringUtils.isBlank(xml)) {
            log.error("XMLRECORD missing; mapper={}", mapperFile);
            return Collections.emptyMap();
        }

        Map<String,String> fields = ExtractMapper.extractValues(mapperFile, xml);
        if (fields.isEmpty()) {
            log.error("Extraction returned empty map; mapper={}", mapperFile);
        }
        return fields;
    }

    *//** No default logic here. Header wins; else table mapping; else null. *//*
    private String resolveMapperStrict(String kafkaMessage, String mapperHeader) {
        // A) Explicit header (highest priority)
        if (StringUtils.isNotBlank(mapperHeader)) {
            if (resourceExists(mapperHeader)) return mapperHeader;
            log.error("Mapper from header not found on classpath: {}", mapperHeader);
            return null;
        }

        // B) Table-based mapping
        String table = ExtractMapperConfig.extractTableName(kafkaMessage);
        if (StringUtils.isBlank(table)) {
            log.error("Kafka message missing 'table' and no mapper header provided.");
            return null;
        }
        String file = mapperProps.getTableMappers() != null
                ? mapperProps.getTableMappers().get(table)
                : null;
        if (StringUtils.isBlank(file)) {
            log.error("No mapper configured for table={} and no header provided.", table);
            return null;
        }
        if (!resourceExists(file)) {
            log.error("Configured mapper file not found on classpath: {} (table={})", file, table);
            return null;
        }
        return file;
    }

    private boolean resourceExists(String file) {
        return this.getClass().getClassLoader().getResource(file) != null;
    }

    // helpers
    private static String first(Map<String,String> m, String... keys) {
        for (String k : keys) {
            String v = m.get(k);
            if (StringUtils.isNotBlank(v)) return v;
        }
        return null;
    }
    private static BigDecimal toAmount(String s) {
        if (StringUtils.isBlank(s)) return null;
        try { return new BigDecimal(s.replace(",", "").trim()); } catch (Exception e) { return null; }
    }
    private static List<String> splitAccounts(String raw) {
        if (StringUtils.isBlank(raw)) return List.of();
        return Arrays.stream(raw.split("[\\^|,\\s]+")).map(String::trim).filter(StringUtils::isNotBlank).toList();
    }
    private AlertPayload buildPayload(SubscriberRecord sub, String customerNo, String accountNo,
                                      BigDecimal amount, String currency, String transType, String company) {
        List<String> accounts = new ArrayList<>();
        if (sub != null && "YES".equalsIgnoreCase(sub.getAllAccounts() == null ? "" : sub.getAllAccounts().trim())) {
            accounts = splitAccounts(sub.getAccountNumber());
        } else if (StringUtils.isNotBlank(accountNo)) {
            accounts.add(accountNo);
        }
        return AlertPayload.builder()
                .customerNo(customerNo)
                .accounts(accounts)
                .amount(amount)
                .currency(currency)
                .email(sub != null ? sub.getEmail() : null)
                .mobileNumber(sub != null ? sub.getMobileNumber() : null)
                .transType(transType)
                .company(company)
                .build();
    }
}*/
