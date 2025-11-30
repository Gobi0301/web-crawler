package com.softtwig.crawler.web_crawler.webpage;

import java.time.LocalDateTime;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Table("webpage")
public class Webpage {

	
	    @Id
	    private Long id;
	    private String url;
	    private String title;
	    private String companyName;
	    private String experience;
	    private String keySkills;
	    private String location;
	    private LocalDateTime lastCrawled;
}
