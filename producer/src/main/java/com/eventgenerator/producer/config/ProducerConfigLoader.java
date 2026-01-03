package com.eventgenerator.producer.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class ProducerConfigLoader {

    public static Properties load(String fileName) {
        try (InputStream is = ProducerConfigLoader.class
                .getClassLoader()
                .getResourceAsStream(fileName)) {

            if (is == null) {
                throw new IllegalStateException(fileName + " not found");
            }

            Properties props = new Properties();
            props.load(is);
            return props;

        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}

