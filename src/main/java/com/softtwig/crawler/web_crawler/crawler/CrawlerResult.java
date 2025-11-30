package com.softtwig.crawler.web_crawler.crawler;

import java.util.List;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor

public class CrawlerResult {

	@Id
	private Long id;
	
    private String url;
    private String title;
    private String companyName;
    private String experience;
    private String keySkills;
    private String location;

    
    private List<String> hyperlinks;
    private Integer depth = 0;
    private List<String> paginationLinks;
  
}
