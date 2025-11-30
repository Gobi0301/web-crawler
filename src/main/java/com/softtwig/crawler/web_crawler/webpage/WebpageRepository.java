package com.softtwig.crawler.web_crawler.webpage;

import java.time.LocalDateTime;

import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.r2dbc.repository.R2dbcRepository;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Repository
public interface WebpageRepository extends ReactiveCrudRepository<Webpage, Long>  {

	@Query("SELECT * FROM webpage WHERE LOWER(content) LIKE LOWER(CONCAT('%', :search, '%')) " +
	           "OR LOWER(title) LIKE LOWER(CONCAT('%', :search, '%'))")
	    Flux<Webpage> findAllByContentLikeOrTitleLike(String search);

	    @Query("UPDATE webpage SET title = :title, content = :content, last_crawled = :lastCrawled WHERE url = :url")
	    Mono<Integer> updateWebpage(String title, String content, LocalDateTime lastCrawled, String url);
	
}
