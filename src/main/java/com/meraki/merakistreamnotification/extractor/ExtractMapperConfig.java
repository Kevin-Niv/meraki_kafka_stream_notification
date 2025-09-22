package com.meraki.merakistreamnotification.extractor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;


@Component
@Slf4j
public class ExtractMapperConfig {

    static class FieldMapping {
        String fieldName;
        int fieldNumber;
        int fieldPos;
        boolean isMultiValue;

        public FieldMapping(String fieldName, int fieldNumber, int fieldPos, boolean isMultiValue) {
            this.fieldName = fieldName;
            this.fieldNumber = fieldNumber;
            this.fieldPos = fieldPos;
            this.isMultiValue = isMultiValue;
        }
    }

    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final ConcurrentHashMap<String, FieldMapping> fieldMappings = new ConcurrentHashMap<>();

    public static void loadFieldMappings(String fileName) {
        try {
            log.info("Loading field mappings from: " + fileName);

            // Clear previous mappings
            fieldMappings.clear();

            InputStream inputStream = ExtractMapperConfig.class.getClassLoader().getResourceAsStream(fileName);
            if (inputStream == null) {
                log.error("File not found: {}", fileName);
                return;
            }

            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            DocumentBuilder builder = factory.newDocumentBuilder();
            Document doc = builder.parse(inputStream);
            doc.getDocumentElement().normalize();

            NodeList nodeList = doc.getElementsByTagName("t24report");
            for (int temp = 0; temp < nodeList.getLength(); temp++) {
                Node node = nodeList.item(temp);
                if (node.getNodeType() == Node.ELEMENT_NODE) {
                    Element eElement = (Element) node;
                    String fieldName = eElement.getElementsByTagName("fieldName").item(0).getTextContent();
                    log.info("Mapping field: " + fieldName);
                    int fieldNumber = Integer.parseInt(eElement.getElementsByTagName("fieldNumber").item(0).getTextContent());
                    int fieldPos = Integer.parseInt(eElement.getElementsByTagName("fieldPos").item(0).getTextContent());

                    boolean isMultiValue = false;
                    if (eElement.getElementsByTagName("multiValue").getLength() > 0) {
                        String multiValue = eElement.getElementsByTagName("multiValue").item(0).getTextContent();
                        isMultiValue = "Y".equalsIgnoreCase(multiValue);
                    }

                    // Add all fields except RECID
                    if (!"RECID".equalsIgnoreCase(fieldName)) {
                        fieldMappings.put(fieldName, new FieldMapping(fieldName, fieldNumber, fieldPos, isMultiValue));
                    }
                }
            }
        } catch (Exception e) {
            log.error("Error loading field mappings from file: {}", fileName, e);
        }
    }

    public static String extractTableName(String kafkaMessage) {
        try {
            JsonNode rootNode = objectMapper.readTree(kafkaMessage);
            return rootNode.path("table").asText();
        } catch (Exception e) {
            log.error("Error extracting table name from message: ", e);
            return null;
        }
    }

//    public static void processKafkaMessage(String kafkaMessage) {
//        String tableName = extractTableName(kafkaMessage);
//        if (tableName == null || tableName.isEmpty()) {
//            log.error("Table name not found in the Kafka message.");
//            return;
//        }
//
//        // Determine the correct mapper file based on the table name
//        switch (tableName) {
//            case "T24.FKES_ACCOUNT":
//                loadFieldMappings("AccountMapper.xml");
//                break;
//            case "T24.FBNK.CUSTOMER":
//                loadFieldMappings("CustomerMapper.xml");
//                break;
//            case "T24.FKES_FUNDS_TRANSFER":
//                loadFieldMappings("FundsTransferMapper.xml");
//                break;
//            case "T24.FKES_CATEG_ENTRY":
//                loadFieldMappings("CategEntryMapper.xml");
//                break;
//            case "T24.FKES_STMT_ENTRY":
//                loadFieldMappings("StmtEntryMapper.xml");
//                break;
//            case "T24.F_DATES":
//                loadFieldMappings("DatesMapper.xml");
//                break;
//            // To confirm Table Name:
//            case "T24_FBNK_CURRENCY":
//                loadFieldMappings("CurrencyMapper.xml");
//                break;
//            case "T24_FBNK_LIMIT":
//                loadFieldMappings("LimitsMapper.xml");
//                break;
//            case "T24_FKES_TELLER":
//                loadFieldMappings("TellerMapper.xml");
//                break;
//            case "T24_FKES_AC_LOCKED_EVENTS":
//                loadFieldMappings("AcLockedEventsMapper.xml");
//                break;
//
//            default:
//                log.error("No mapper file found for the table: " + tableName);
//                return;
//        }
//
//        // Extract the XML string from the Kafka message
//        String xmlRecord = extractXmlRecord(kafkaMessage);
//        if (xmlRecord != null) {
//            Map<String, String> extractedValues = extractValues(xmlRecord);
//            log.info("Extracted values: " + extractedValues);
//        } else {
//            log.error("No XML record found in the message.");
//        }
//    }

/*    public static String extractXmlRecord(String kafkaMessage) {
        try {
            JsonNode rootNode = objectMapper.readTree(kafkaMessage);
            return rootNode.path("after").path("XMLRECORD").asText();
        } catch (Exception e) {
            log.error("Error extracting XML record from message: ", e);
            return null;
        }
    }*/
    public static String extractXmlRecord(String kafkaMessage) {
        if (kafkaMessage == null || kafkaMessage.isBlank()) return null;

        String msg = kafkaMessage.trim();

        // If the message already contains <row>…</row>, just return it (works for raw XML too)
        if (msg.contains("<row") && msg.contains("</row>")) {
            return msg.substring(msg.indexOf("<row"), msg.indexOf("</row>") + "</row>".length());
        }

        // Sanitize: keep only the first full JSON object (guards against stray braces/junk)
        int first = msg.indexOf('{');
        int last  = msg.lastIndexOf('}');
        if (first >= 0 && last > first) {
            msg = msg.substring(first, last + 1);
        }

        try {
            JsonNode rootNode = objectMapper.readTree(msg);
            JsonNode xmlNode = rootNode.at("/after/XMLRECORD");
            if (!xmlNode.isMissingNode()) {
                String xml = xmlNode.asText();
                return (xml == null || xml.isBlank()) ? null : xml;
            }
            // (Optional) also support flat: {"XMLRECORD":"..."}
            xmlNode = rootNode.path("XMLRECORD");
            if (!xmlNode.isMissingNode()) {
                String xml = xmlNode.asText();
                return (xml == null || xml.isBlank()) ? null : xml;
            }
            return null;
        } catch (Exception e) {
            // Don't spam ERROR for non-JSON cases; they can legitimately occur
            // Switch to debug so your logs stay clean during normal operation
            // log.debug("extractXmlRecord: JSON parse failed after sanitize", e);
            return null;
        }
    }

    public static Map<String, String> extractValues(String xmlString) {
        Map<String, String> extractedValues = new ConcurrentHashMap<>();

        // Extract "pos" and "op_ts" values
        String pos = extractPosValue(xmlString);
        if (pos != null && !pos.isEmpty()) {
            extractedValues.put("pos", pos);
        }
        String opTs = extractOpTsValue(xmlString);
        if (opTs != null && !opTs.isEmpty()) {
            extractedValues.put("op_ts", opTs);
        }

        // Iterate through fieldMappings to extract values
        for (Map.Entry<String, FieldMapping> entry : fieldMappings.entrySet()) {
            String fieldName = entry.getKey();
            FieldMapping mapping = entry.getValue();
            int fieldNumber = mapping.fieldNumber;
            int fieldPos = mapping.fieldPos;
            boolean isMultiValue = mapping.isMultiValue;

            if (isMultiValue) {
                List<String> values = extractMultiValues(xmlString, fieldNumber);
                if (!values.isEmpty()) {
                    extractedValues.put(fieldName, String.join("|", values));
                }
            } else {
                String value = extractSingleValue(xmlString, fieldNumber, fieldPos);
                if (value != null) {
                    extractedValues.put(fieldName, value);
                }
            }
        }

        // Extract RECID value separately
        String recid = extractRecidValue(xmlString);
        if (recid != null) {
            extractedValues.put("RECID", recid);
        }

        return extractedValues;
    }
    private static String extractSingleValue(String xmlString, int fieldNumber, int fieldPos) {
        String value = null;

        // Check if the field has a specific position
        if (fieldPos != -1) {
            int startPos = xmlString.indexOf("<c" + fieldNumber + " m='" + fieldPos + "'>");
            if (startPos != -1) {
                startPos = xmlString.indexOf(">", startPos) + 1;
                int endPos = xmlString.indexOf("</c" + fieldNumber + ">", startPos);
                if (endPos != -1) {
                    value = xmlString.substring(startPos, endPos).trim();
                }
            }
        }

        // If the value is not found using field position, try using field number
        if (value == null && fieldNumber != -1) {
            int startPos = xmlString.indexOf("<c" + fieldNumber + ">");
            if (startPos != -1) {
                startPos += ("<c" + fieldNumber + ">").length();
                int endPos = xmlString.indexOf("</c" + fieldNumber + ">", startPos);
                if (endPos != -1) {
                    value = xmlString.substring(startPos, endPos).trim();
                }
            }
        }

        return value;
    }

    private static List<String> extractMultiValues(String xmlString, int fieldNumber) {
        List<String> values = new ArrayList<>();
        int startPos = 0;

        while (startPos != -1) {
            startPos = xmlString.indexOf("<c" + fieldNumber + " m='", startPos);
            if (startPos != -1) {
                startPos = xmlString.indexOf(">", startPos) + 1;
                int endPos = xmlString.indexOf("</c" + fieldNumber + ">", startPos);
                if (endPos != -1) {
                    String value = xmlString.substring(startPos, endPos).trim();
                    values.add(value);
                    startPos = endPos + 1;
                } else {
                    startPos = -1;
                }
            }
        }

        // Also try to get the default value without the 'm' attribute
        String singleValue = extractSingleValue(xmlString, fieldNumber, -1);
        if (singleValue != null && !singleValue.isEmpty()) {
            values.add(singleValue);
        }

        return values;
    }

    private static String extractRecidValue(String xmlString) {
        String recid = null;
        int startPos = xmlString.indexOf("\"RECID\":\"");
        if (startPos != -1) {
            startPos += "\"RECID\":\"".length();
            int endPos = xmlString.indexOf("\"", startPos);
            if (endPos != -1) {
                recid = xmlString.substring(startPos, endPos).trim();
            }
        }
        return recid;
    }

    private static String extractPosValue(String xmlString) {
        String pos = null;
        int startPos = xmlString.indexOf("\"pos\":\"");
        if (startPos != -1) {
            startPos += "\"pos\":\"".length();
            int endPos = xmlString.indexOf("\"", startPos);
            if (endPos != -1) {
                pos = xmlString.substring(startPos, endPos).trim();
            }
        }
        return pos;
    }

    private static String extractOpTsValue(String xmlString) {
        String opTs = null;
        int startPos = xmlString.indexOf("\"op_ts\":\"");
        if (startPos != -1) {
            startPos += "\"op_ts\":\"".length();
            int endPos = xmlString.indexOf("\"", startPos);
            if (endPos != -1) {
                opTs = xmlString.substring(startPos, endPos).trim();
            }
        }
        return opTs;
    }
}