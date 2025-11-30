package com.softtwig.crawler.web_crawler.crawler;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import io.r2dbc.spi.ConnectionFactory;
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate;
import org.mariadb.r2dbc.MariadbConnectionConfiguration;
import org.mariadb.r2dbc.MariadbConnectionFactory;

@Configuration
public class R2dbcConfig {

	@Bean
    public ConnectionFactory connectionFactory() {
        return new MariadbConnectionFactory(
            MariadbConnectionConfiguration.builder()
                .host("localhost")
                .port(3307)
                .database("webpages")
                .username("webpage_admin")
                .password("webp4ge")
                .build()
        );
    }

    @Bean
    public R2dbcEntityTemplate r2dbcEntityTemplate(ConnectionFactory connectionFactory) {
        return new R2dbcEntityTemplate(connectionFactory);
    }
}
