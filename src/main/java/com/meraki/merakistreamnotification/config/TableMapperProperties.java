package com.meraki.merakistreamnotification.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.Map;

@Getter @Setter
@Component
@ConfigurationProperties(prefix = "t24")
public class TableMapperProperties {
    /** table -> mapper file */
    private Map<String, String> tableMappers = new java.util.HashMap<>();

    /** Use when you have exactly one mapper in YAML (no table parsing). */
    public String singleMapperFile() {
        if (tableMappers == null || tableMappers.isEmpty()) {
            throw new IllegalStateException("t24.table-mappers is empty");
        }
        if (tableMappers.size() > 1) {
            throw new IllegalStateException("Multiple entries in t24.table-mappers; cannot choose a single mapper without table parsing");
        }
        return tableMappers.values().iterator().next();
    }
}
