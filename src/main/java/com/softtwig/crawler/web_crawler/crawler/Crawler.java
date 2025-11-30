package com.softtwig.crawler.web_crawler.crawler;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;
import org.openqa.selenium.By;
import org.openqa.selenium.JavascriptExecutor;
import org.openqa.selenium.TimeoutException;
import org.openqa.selenium.WebDriver;
import org.openqa.selenium.chrome.ChromeDriver;
import org.openqa.selenium.chrome.ChromeOptions;
import org.openqa.selenium.support.ui.ExpectedConditions;
import org.openqa.selenium.support.ui.WebDriverWait;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import com.softtwig.crawler.web_crawler.webpage.Webpage;
import com.softtwig.crawler.web_crawler.webpage.WebpageRepository;
import com.softtwig.crawler.web_crawler.crawler.*;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;




import javax.net.ssl.SSLContext;

import javax.net.ssl.X509TrustManager;
import java.security.NoSuchAlgorithmException;
import java.security.KeyManagementException;
import java.security.cert.X509Certificate;



import lombok.AllArgsConstructor;

@Component
@AllArgsConstructor
public class Crawler {
	 private final Logger logger = LoggerFactory.getLogger(getClass());
	    private final WebpageRepository repository;
	    private final CrawlerOptions crawlerOptions;
	   
	    private final WebDriver webDriver;
	    private final WebClient webClient;
	    
	    private final Set<String> visitedLinks = ConcurrentHashMap.newKeySet();
	  
	   private static final int MAX_PAGES = 5;
	   
	 
	   @Scheduled(fixedDelayString = "${crawler.schedule-delay-millis}", initialDelay = 0)
	   public void crawl() {
	       Flux<CrawlerCommand> commands = Flux.just(new CrawlerCommand(crawlerOptions.getSeed(), 1))
	           .doOnSubscribe(s -> logger.info(" Subscribed to CrawlerCommand Flux"))
	           .doOnNext(cmd -> logger.info(" Emitted command: {}", cmd))
	           .switchIfEmpty(Mono.fromRunnable(() -> logger.warn(" No initial crawler command!")));

	       crawl(commands, crawlerOptions.getDepth())
	           .flatMap(result -> saveResult(result) // Save each result before continuing
	               .thenReturn(result) // Continue crawling only after saving
	           )
	           .concatMap(result -> crawl(getNextCommands(result), crawlerOptions.getDepth())) // Crawl next pages
	           .doOnError(error -> logger.error(" Error during crawling: {}", error.getMessage()))
	           .doOnComplete(() -> logger.info(" Crawling completed"))
	           .subscribe();
	   }


	   

	     
	    /**
	     * Initial web crawler command.
	     * @param commands
	     * @param maxDepth
	     * @return
	     */
	   public Flux<CrawlerResult> crawl(Flux<CrawlerCommand> commands, int maxDepth) {
		    return commands
		        .doOnSubscribe(s -> logger.info(" Subscribed to crawl()"))  // Log when crawl starts
		        .doOnNext(command -> logger.info(" Processing command: {}", command))
		        .filter(command -> command.getDepth() <= maxDepth)
		        .filter(command -> command.getSeed().startsWith(crawlerOptions.getSeed()))
		        .distinct(CrawlerCommand::getSeed)
		        .doOnNext(command -> logger.info(" Command after filtering: {}", command))
		        .concatMap(command -> getResult(command)
		            .doOnSuccess(results -> logger.info(" getResult() returned {} results for command: {}", 
		                                                results.size(), command))
		            .flatMapMany(results -> {
		                if (results.isEmpty()) {
		                    logger.warn(" No results found for command: {}", command);
		                }
		                return Flux.fromIterable(results);
		            })
		        )
		        .concatMap(result -> saveResult(result) // Save to DB first
		            .thenReturn(result) // Continue only after saving
		        )
		        .concatMap(result -> crawl(getNextCommands(result), maxDepth)) // Crawl recursively
		        .doOnError(error -> logger.error(" Error in crawl(): {}", error.getMessage()))
		        .doOnComplete(() -> logger.info(" Crawling completed"));
		}
	   
	   private Mono<Void> saveResult(CrawlerResult result) {
	        Webpage webpage = new Webpage(
	            null,
	            result.getUrl(),
	            result.getTitle(),
	            result.getCompanyName(),
	            result.getExperience(),
	            result.getKeySkills(),
	            result.getLocation(),
	            LocalDateTime.now()
	        );
	        return repository.save(webpage)
	            .doOnSuccess(saved -> logger.info(" Job listing stored: {} ({})", saved.getTitle(), saved.getUrl()))
	            .doOnError(error -> logger.error(" Error saving job listing: {}", error.getMessage()))
	            .then();
	    }

	   
	   private Flux<CrawlerCommand> getNextCommands(CrawlerResult result) {
		    return Flux.fromIterable(result.getHyperlinks())
		        .map(link -> new CrawlerCommand(link, result.getDepth() + 1));
		}

	    /**
	     * Follow-up web crawler command.
	     * @param result
	     * @param maxDepth
	     * @return
	     */
	    public Flux<CrawlerResult> crawl(CrawlerResult result, int maxDepth) {
	        return Mono.just(result).mergeWith(crawl(getNextCommands(result), maxDepth));
	    }

	    

	    private Mono<List<CrawlerResult>> getResult(CrawlerCommand command) {
	        return Mono.just(command)
	            .map(CrawlerCommand::getSeed)
	            .flatMap(seed -> {
	                if (!visitedLinks.add(seed)) {
	                    logger.info("Skipping already visited link: {}", seed);
	                    return Mono.just(Collections.emptyList());
	                }

	                return getDocument(seed)
	                    .doOnNext(document -> logger.info("Retrieved document from {}", seed))
	                    .flatMap(document -> getCrawlerResult(document, command.getDepth()))
	                    .map(results -> (List<CrawlerResult>) results)  // Explicit cast
	                    .doOnNext(results -> logger.info(" Extracted {} results from {}", results.size(), seed))
	                    .flatMap(resultList -> processPaginationLinks(resultList, command.getDepth()))
	                    .map(results -> (List<CrawlerResult>) results)  // Explicit cast again
	                    .switchIfEmpty(Mono.fromRunnable(() -> logger.warn(" No results found for {}", seed)));
	            })
	            .map(results -> (List<CrawlerResult>) results)  // Ensure final type
	            .doOnNext(results -> logger.info(" Returning {} results from getResult()", results.size()));
	    }




	   

	    private Mono<List<CrawlerResult>> processPaginationLinks(List<CrawlerResult> results, int currentDepth) {
	        List<String> paginationLinks = results.stream()
	            .flatMap(r -> Optional.ofNullable(r.getPaginationLinks())
	                    .orElse(Collections.emptyList())
	                    .stream())
	            .distinct()
	            .filter(this::isWithinPageLimit)
	            .filter(link -> !visitedLinks.contains(link)) // Ensure we do not revisit
	            .limit(MAX_PAGES)
	            .toList();

	        // Stop further crawling if we already have 10 links
	        if (visitedLinks.size() >= MAX_PAGES || paginationLinks.isEmpty()) {
	            logger.info("Stopping pagination at {} links", visitedLinks.size());
	            return Mono.just(results);
	        }

	        // Mark these links as visited
	        visitedLinks.addAll(paginationLinks);

	        return Flux.fromIterable(paginationLinks)
	            .flatMap(link -> {
	                logger.info("Crawling pagination link: {}", link);
	                return getResult(new CrawlerCommand(link, currentDepth + 1))
	                    .doOnSuccess(res -> {
	                        if (res != null && !res.isEmpty()) {
	                            logger.info("Successfully crawled pagination link: {}", link);
	                        } else {
	                            logger.warn("No results found for pagination link: {}", link);
	                        }
	                    });
	            })
	            .flatMap(Flux::fromIterable)
	            .collectList()
	            .map(childResults -> {
	                List<CrawlerResult> allResults = new ArrayList<>(results);
	                allResults.addAll(childResults);
	                logger.info("Pagination added {} results, total: {}", childResults.size(), allResults.size());
	                return allResults;
	            });
	    }

	    /**
	     * Helper method to check if a link is within the allowed page limit (page=1 to page=10).
	     */
	    private boolean isWithinPageLimit(String link) {
	        Matcher matcher = Pattern.compile("page=(\\d+)").matcher(link);
	        if (matcher.find()) {
	            int pageNum = Integer.parseInt(matcher.group(1));
	            if (pageNum > MAX_PAGES) {
	                logger.info(" Skipping pagination link: {} (Page {} exceeds limit of {})", link, pageNum, MAX_PAGES);
	                return false; // Skip pages beyond MAX_PAGE_NUMBER
	            }
	        }
	        return true; // Process only pages <= 10
	    }




	    private List<String> extractPaginationLinks(Document document) {
	        return document.select("div.styles_pages__v1rAK a[href]").eachAttr("href")
	            .stream()
	            .map(link -> link.startsWith("http") ? link : "https://www.naukri.com" + link)
	            .limit(10)
	            .collect(Collectors.toList());
	    }

	    
	    private Mono<List<CrawlerResult>> getCrawlerResult(Document document, int depth) {  
	        // Extract all hyperlinks  
	        List<String> hyperlinks = document.select("a[href]").eachAttr("abs:href");

	        // Extract pagination links  
	        List<String> paginationLinks = extractPaginationLinks(document); // Ensure absolute URLs

	        
	        // Extract property links  
	        List<String> jobLinks = document.select("div.job-card-container a[href]")
                    .eachAttr("abs:href");



	        // Fetch property details for each listing  
	        return Flux.fromIterable(jobLinks)
	                .flatMap(this::fetchJobDetails)  
	                .collectList()
	                .doOnNext(results -> {
	                    if (results.isEmpty()) {
	                        logger.warn(" No job details extracted from {}", document.location());
	                    } else {
	                        logger.info(" Extracted {} job details from {}", results.size(), document.location());
	                    }
	                })
	                .map(jobDetails -> jobDetails.stream()
	                    .map(jobDetail -> new CrawlerResult(
	                        null,
	                        document.location(),
	                        
	                        document.title(),
	                        jobDetail.getCompanyName(),
	                       jobDetail.getExperience(),
	                       jobDetail.getKeySkills(),
	                       jobDetail.getLocation(),
	                        hyperlinks,
	                        depth,
	                        paginationLinks))
	                    .collect(Collectors.toList()));  // Ensure a List<CrawlerResult> is returned
	        }

	    
	    
	    private Mono<CrawlerResult> fetchJobDetails(String jobUrl) {
	    	  return Mono.fromCallable(() -> {
	              // Set up Selenium WebDriver
	    			// System.setProperty("webdriver.chrome.driver", "C:\\study\\web-crawler\\driver\\chromedriver.exe");
	              ChromeOptions options = new ChromeOptions();
	              //options.addArguments("--headless"); // Run in headless mode
	              options.addArguments("--disable-gpu", "--no-sandbox");
	          	options.addArguments("--disable-blink-features=AutomationControlled");
	          	options.addArguments("user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.6998.36 Safari/537.36"); // Set User-Agent

	              WebDriver driver = new ChromeDriver(options);
	              driver.get(jobUrl);

	              try {
	                  // Wait for the page to load
	                  WebDriverWait wait = new WebDriverWait(driver, Duration.ofSeconds(10));
	                  wait.until(webDriver -> ((ChromeDriver) webDriver).executeScript("return document.readyState").equals("complete"));
	              } catch (TimeoutException e) {
	                  System.out.println("Page load timed out: " + jobUrl);
	              }

	              // Get the fully rendered HTML
	              String pageSource = driver.getPageSource();
	              driver.quit(); // Close WebDriver

	              // Parse with Jsoup
	              Document jobDoc = Jsoup.parse(pageSource);
	              Elements jobContainer = jobDoc.select("div.p5");

	              if (jobContainer.isEmpty()) {
	                  return new CrawlerResult(null, jobUrl, "N/A", "N/A", "N/A", "N/A", "N/A", List.of(), 0, List.of());
	              }

	              // Extract job details
	              String title = jobContainer.select("h1.t-24 t-bold inline").text().isEmpty() ? "N/A" : jobContainer.select("h1.styles_jd-header-title__rZwM1").text();
	              String companyName = jobContainer.select("div.job-details-jobs-unified-top-card__company-name a").text();
	              if (companyName.isEmpty()) {
	                  companyName = "N/A";
	              }
	              
	              String experience = jobContainer.select("div.styles_jhc__exp__k_giM span").text().isEmpty() ? "N/A" : jobContainer.select("div.styles_jhc__exp__k_giM span").text();
	              String location = jobContainer.select("div.t-black--light.mt2 span.tvm__text").first().text();
	              if (location.isEmpty()) {
	                  location = "N/A";
	              }

	              System.out.println("Location: " + location);
//	              List<String> keySkillsList = jobContainer.select(".tags-gt .tag-li").eachText();
//	              String keySkills = keySkillsList.isEmpty() ? "N/A" : String.join(", ", keySkillsList);
	              
	              String skills = jobContainer.select("span.ui-label.text-body-small span[aria-hidden=true]").text();
	              skills = skills.replaceAll(".*skills match: ", "").trim(); // Remove prefix text

	              if (skills.isEmpty()) {
	                  skills = "N/A";
	              }
	              List<String> hyperlinks = jobContainer.select("a[href]").eachAttr("abs:href");

	              return new CrawlerResult(null, jobUrl, title, companyName, experience, skills, location, hyperlinks, 0, List.of());
	          });
	      }
	    


	    private String getTextSafely(Document doc, String selector) {
	        Element element = doc.selectFirst(selector);
	        return element != null ? element.text() : "N/A";
	    }

	    private String normalizeUrl(String url) {
	        return url.replaceAll("\\?.*", "");
	    }
	    
	  
	 private Mono<Document> getDocument(String seed) {
		 
		 
		 System.setProperty("webdriver.chrome.driver", "C:\\study\\web-crawler\\driver\\chromedriver.exe");

	ChromeOptions options = new ChromeOptions();
	//options.addArguments("--headless"); 
	options.addArguments("--remote-allow-origins=*");
	options.addArguments("--disable-gpu");
	options.addArguments("--no-sandbox");
	options.addArguments("--user-data-dir=C:\\Users\\GobinathanBalraj\\AppData\\Local\\Google\\Chrome\\User Data"); 
	// Correct profile directory
	options.addArguments("--profile-directory=Default");
//Headless mode (no UI)
	options.addArguments("--disable-blink-features=AutomationControlled");  // Prevent detection of automation
	options.addArguments("user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.6998.89 Safari/537.36"); // Set User-Agent
		
		 WebDriver driver = new ChromeDriver(options); 
		 try {
		        driver.get(seed);
		        JavascriptExecutor js = (JavascriptExecutor) driver;
	            for (int i = 0; i < 5; i++) {  // Scroll 5 times to load more jobs
	                js.executeScript("window.scrollBy(0,500);");
	                Thread.sleep(2000); // Wait for new content to load
	            }

		        
	        new WebDriverWait(driver, Duration.ofSeconds(60))
	          .until(webDriver -> ((JavascriptExecutor) webDriver).executeScript("return document.readyState").equals("complete"));
	        
		        WebDriverWait wait = new WebDriverWait(driver, Duration.ofSeconds(90));
	        wait.until(ExpectedConditions.presenceOfElementLocated(By.cssSelector("ul li")));
		        

//((JavascriptExecutor) driver).executeScript("arguments[0].scrollIntoView(true);", wait);
//System.out.println(wait);
//	        
	        logger.debug("Page loaded: {}", driver.getCurrentUrl());
	        
		        String renderedHtml = driver.getPageSource();
		        Document document = Jsoup.parse(renderedHtml);
		        System.out.println(document);
	            return Mono.just(document).subscribeOn(Schedulers.boundedElastic()).timeout(Duration.ofSeconds(60));
		    } 
		    catch (Exception e) {
		        logger.error("Could not fetch from seed {}", seed, e);
		        return Mono.empty();
		    } finally {
		        driver.quit();
		    }
		    
		    
	}
	   
}
