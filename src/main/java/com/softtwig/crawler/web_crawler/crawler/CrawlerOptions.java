package com.softtwig.crawler.web_crawler.crawler;


import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
@Data
@Component
@ConfigurationProperties(prefix = "crawler")
public class CrawlerOptions {

	    private String seed;
	    private int depth;
	    private int scheduleDelayMillis;
	   
}
