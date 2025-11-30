package com.softtwig.crawler.web_crawler;

import org.springframework.boot.SpringApplication;

public class TestWebCrawlerApplication {

	public static void main(String[] args) {
		SpringApplication.from(WebCrawlerApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
