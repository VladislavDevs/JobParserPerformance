package org.example.config;

import io.netty.channel.ChannelOption;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;

@Configuration
public class WebClientConfig {

    private static final Logger log = LoggerFactory.getLogger(WebClientConfig.class);

    @Bean
    public WebClient trudvsemWebClient(WebClient.Builder builder,
                                       @Value("${trudvsem.api.base-url}") String baseUrl) {

        HttpClient httpClient = HttpClient.create()
                .followRedirect(true)                              // http→https редирект
                .responseTimeout(Duration.ofSeconds(60))           // ожидание ответа
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 30_000);

        return builder
                .baseUrl(baseUrl)
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .codecs(c -> c.defaultCodecs().maxInMemorySize(16 * 1024 * 1024)) // 16 MB
                .defaultHeader(HttpHeaders.USER_AGENT, "Mozilla/5.0 JobParser/1.0")
                .defaultHeader(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON_VALUE)
                .filter(ExchangeFilterFunction.ofRequestProcessor(req -> {
                    log.debug("[HTTP] REQUEST: {} {}", req.method(), req.url());
                    return Mono.just(req);
                }))
                .filter(ExchangeFilterFunction.ofResponseProcessor(resp -> {
                    log.debug("[HTTP] RESPONSE: {}", resp.statusCode());
                    return Mono.just(resp);
                }))
                .build();
    }
}