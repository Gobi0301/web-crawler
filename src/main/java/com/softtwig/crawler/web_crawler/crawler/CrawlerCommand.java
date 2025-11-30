package com.softtwig.crawler.web_crawler.crawler;



import lombok.AllArgsConstructor;
import lombok.Data;

@AllArgsConstructor
@Data
public class CrawlerCommand {

	   private String seed;
	    private int depth;
}
