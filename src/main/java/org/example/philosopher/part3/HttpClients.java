package org.example.philosopher.part3;

import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

/** Client HTTP avec délais bornés : aucun appel entre services ne bloque indéfiniment. */
public final class HttpClients {

    private HttpClients() {
    }

    public static RestClient withTimeout(RestClient.Builder builder, Duration timeout) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(timeout);
        factory.setReadTimeout(timeout);
        return builder.requestFactory(factory).build();
    }
}
