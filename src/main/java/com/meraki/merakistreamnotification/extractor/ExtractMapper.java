package com.meraki.merakistreamnotification.extractor;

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
public class ExtractMapper {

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

    // Cache: filename -> (fieldName -> FieldMapping)
    private static final Map<String, Map<String, FieldMapping>> FILE_FIELD_MAPPINGS = new ConcurrentHashMap<>();

    /** Load once per file; return the mapping to the caller. */
    public Map<String, FieldMapping> loadFieldMappings(String fileName) {
        return FILE_FIELD_MAPPINGS.computeIfAbsent(fileName, this::parseMapperFile);
    }

    private Map<String, FieldMapping> parseMapperFile(String fileName) {
        long t0 = System.nanoTime();
        // IMPORTANT: read from classpath subfolder "mappers/"
        try (InputStream inputStream = getClass().getClassLoader().getResourceAsStream("mappers/" + fileName)) {
            if (inputStream == null) {
                throw new IllegalStateException("Mapper file not found on classpath: mappers/" + fileName);
            }

            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            // Harden parser a bit
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setXIncludeAware(false);
            factory.setExpandEntityReferences(false);

            DocumentBuilder builder = factory.newDocumentBuilder();
            Document doc = builder.parse(inputStream);
            doc.getDocumentElement().normalize();

            Map<String, FieldMapping> fieldMappings = new ConcurrentHashMap<>();
            NodeList nodeList = doc.getElementsByTagName("t24report");
            for (int i = 0; i < nodeList.getLength(); i++) {
                Node node = nodeList.item(i);
                if (node.getNodeType() != Node.ELEMENT_NODE) continue;

                Element e = (Element) node;
                String fieldName = textOf(e, "fieldName");
                if ("RECID".equalsIgnoreCase(fieldName)) continue; // skip RECID

                int fieldNumber = parseInt(textOf(e, "fieldNumber"), -1);
                int fieldPos    = parseInt(textOf(e, "fieldPos"), -1);
                boolean isMulti = "Y".equalsIgnoreCase(textOf(e, "multiValue"));

                fieldMappings.put(fieldName, new FieldMapping(fieldName, fieldNumber, fieldPos, isMulti));
            }

            log.info("Loaded {} mappings from {} in {} ms",
                    fieldMappings.size(), fileName, (System.nanoTime() - t0) / 1_000_000);
            return fieldMappings;

        } catch (Exception e) {
            log.error("Error loading field mappings from file: {}", fileName, e);
            throw new IllegalStateException("Failed to load mapper " + fileName, e);
        }
    }

    private static String textOf(Element parent, String tag) {
        NodeList nl = parent.getElementsByTagName(tag);
        return (nl.getLength() > 0 && nl.item(0) != null) ? nl.item(0).getTextContent().trim() : "";
    }

    private static int parseInt(String s, int def) {
        try { return Integer.parseInt(s); } catch (Exception ignore) { return def; }
    }

    // =================== your existing extraction methods ===================

    public Map<String, String> extractValues(String fileName, String xmlString) {
        // Ensure mappings are loaded (cached)
        Map<String, FieldMapping> fieldMappings = loadFieldMappings(fileName);

        Map<String, String> extractedValues = new ConcurrentHashMap<>();

        // NOTE: If xmlString is the pure <row> XML (not the full Kafka JSON),
        // these JSON lookups will be empty. That’s fine, or remove them.
        String pos  = extractPosValue(xmlString);
        if (pos != null && !pos.isEmpty()) extractedValues.put("pos", pos);

        String opTs = extractOpTsValue(xmlString);
        if (opTs != null && !opTs.isEmpty()) extractedValues.put("op_ts", opTs);

        for (Map.Entry<String, FieldMapping> entry : fieldMappings.entrySet()) {
            String fieldName = entry.getKey();
            FieldMapping m = entry.getValue();

            if (m.isMultiValue) {
                List<String> values = extractMultiValues(xmlString, m.fieldNumber);
                if (!values.isEmpty()) extractedValues.put(fieldName, String.join("|", values));
            } else {
                String value = extractSingleValue(xmlString, m.fieldNumber, m.fieldPos);
                if (value != null) extractedValues.put(fieldName, value);
            }
        }

        String recid = extractRecidValue(xmlString);
        if (recid != null) extractedValues.put("RECID", recid);

        log.debug("Extracted values: {}", extractedValues);
        return extractedValues;
    }
/*public class ExtractMapper {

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
    //private static final Map<String, FieldMapping> fieldMappings = new ConcurrentHashMap<>();
    // A Map to store field mappings per file
    private static final Map<String, Map<String, FieldMapping>> fileFieldMappings = new ConcurrentHashMap<>();

    public static void loadFieldMappings(String fileName) {
        try {
            log.info(" +++++++++++++++++++++ loadFieldMappings +++++++++++++++++++++: fileName"+fileName);
            InputStream inputStream = ExtractMapper.class.getClassLoader().getResourceAsStream(fileName);
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            DocumentBuilder builder = factory.newDocumentBuilder();
            Document doc = builder.parse(inputStream);
            doc.getDocumentElement().normalize();

            Map<String, FieldMapping> fieldMappings = new ConcurrentHashMap<>();
            NodeList nodeList = doc.getElementsByTagName("t24report");
            for (int temp = 0; temp < nodeList.getLength(); temp++) {
                Node node = nodeList.item(temp);
                if (node.getNodeType() == Node.ELEMENT_NODE) {
                    Element eElement = (Element) node;
                    String fieldName = eElement.getElementsByTagName("fieldName").item(0).getTextContent();
                    log.info("|||||||||||||||||||||||||||||||||||||||||||||==="+fieldName);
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
            // Store mappings in the fileFieldMappings map
            fileFieldMappings.put(fileName, fieldMappings);
        } catch (Exception e) {
            log.error("Error loading field mappings from file: {}", fileName, e);
        }
    }

    public static Map<String, String> extractValues(String fileName, String xmlString) {

        Map<String, String> extractedValues = new ConcurrentHashMap<>();

        // Extract the "pos" value
        String pos = extractPosValue(xmlString);
        if (pos != null && !pos.isEmpty()) {
            extractedValues.put("pos", pos);
        }

        // Extract the "op_ts" value
        String opTs = extractOpTsValue(xmlString);
        if (opTs != null && !opTs.isEmpty()) {
            extractedValues.put("op_ts", opTs);
        }

        // Retrieve the field mappings for the specific file
        Map<String, FieldMapping> fieldMappings = fileFieldMappings.get(fileName);
        if (fieldMappings == null) {
            log.error("No field mappings found for file: {}", fileName);
            return extractedValues;
        }

        // Iterate through fieldMappings to extract values
        for (Map.Entry<String, FieldMapping> entry : fieldMappings.entrySet()) {

            String fieldName = entry.getKey();
            log.info("Processing field: {}", fieldName);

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
                log.info("Extracted value: {} for field: {}", value, fieldName);
            }

            log.info("Current extracted values: {}", extractedValues);
        }

        // Extract RECID value separately
        String recid = extractRecidValue(xmlString);
        if (recid != null) {
            extractedValues.put("RECID", recid);
        }

        log.info("Final extracted values: {}", extractedValues);
        return extractedValues;
    }*/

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
