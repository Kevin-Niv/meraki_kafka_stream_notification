package com.meraki.merakistreamnotification.util;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.SneakyThrows;

public class Jsons {
    @SneakyThrows
    public static String toJson(ObjectMapper m, Object o) {
        return m.writeValueAsString(o);
    }
}
