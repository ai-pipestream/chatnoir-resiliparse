package org.example.warcpipeline;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * What we learned about one web page. This is the line the REST endpoint
 * writes for each record.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record AnalyzedDocument(
        String uri,
        Integer httpStatus,
        String contentType,
        String title,
        String language,
        double languageConfidence,
        int characters,
        Integer sentences,
        String firstSentence,
        boolean truncated) {
}
