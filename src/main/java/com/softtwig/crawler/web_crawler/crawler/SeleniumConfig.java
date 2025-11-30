package com.softtwig.crawler.web_crawler.crawler;

import org.openqa.selenium.WebDriver;
import org.openqa.selenium.chrome.ChromeDriver;
import org.openqa.selenium.chrome.ChromeOptions;
import io.github.bonigarcia.wdm.WebDriverManager;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class SeleniumConfig {

	 @Bean
	    public WebDriver webDriver() {
	        WebDriverManager.chromedriver().setup(); // Auto-downloads ChromeDriver
	        ChromeOptions options = new ChromeOptions();
	        options.addArguments("--headless=new"); // Run in headless mode
	        options.addArguments("--no-sandbox");
	        options.addArguments("--disable-dev-shm-usage");
	        return new ChromeDriver(options);
	    }
}
