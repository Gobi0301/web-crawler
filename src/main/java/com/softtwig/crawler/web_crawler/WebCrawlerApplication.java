package com.softtwig.crawler.web_crawler;

import static org.springframework.web.reactive.function.server.RequestPredicates.GET;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.r2dbc.repository.config.EnableR2dbcRepositories;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;

import com.softtwig.crawler.web_crawler.webpage.WebpageHandler;
import com.softtwig.crawler.webcrawlerapi.crawler.CrawlerOptions;

@SpringBootApplication(scanBasePackages = "com.softtwig.crawler.web_crawler")
@EnableScheduling
@EnableR2dbcRepositories(basePackages = "com.softtwig.crawler.web_crawler.webpage")
public class WebCrawlerApplication {

	public static void main(String[] args) {
		SpringApplication.run(WebCrawlerApplication.class, args);
	}

//	
//	    @Bean
//	    @ConfigurationProperties(prefix = "crawler")
//	    public CrawlerOptions crawlerOptions() {
//	        return new CrawlerOptions();
//	    }
//	    
	  

	    @Bean
	    public RouterFunction<ServerResponse> routes(WebpageHandler handler) {
	        return route(GET("/api/webpage"), handler::findAll);
	    }
}
