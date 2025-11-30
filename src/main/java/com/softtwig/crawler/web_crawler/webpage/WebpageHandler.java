package com.softtwig.crawler.web_crawler.webpage;

import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;



import lombok.AllArgsConstructor;
import reactor.core.publisher.Mono;

@Component
@AllArgsConstructor
public class WebpageHandler {

	
	 private static final String SEARCH_ATTRIBUTE = "search";
	    private WebpageRepository repository;

	    public Mono<ServerResponse> findAll(ServerRequest request) {
	        String parameter = request.queryParam(SEARCH_ATTRIBUTE).orElse("");
	        String searchTerm = "%" + parameter + "%"; // Add wildcard for LIKE
	        return ServerResponse.ok().body(repository.findAllByContentLikeOrTitleLike(searchTerm), Webpage.class);   
	        
	    }
}
