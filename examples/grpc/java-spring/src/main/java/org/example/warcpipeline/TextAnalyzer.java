package org.example.warcpipeline;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import opennlp.tools.langdetect.Language;
import opennlp.tools.langdetect.LanguageDetectorModel;
import opennlp.tools.langdetect.ThreadSafeLanguageDetectorME;
import opennlp.tools.sentdetect.SentenceModel;
import opennlp.tools.sentdetect.ThreadSafeSentenceDetectorME;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.HttpHeaders;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.sax.BodyContentHandler;
import org.springframework.stereotype.Component;

/**
 * Turns a record's payload into text with Apache Tika, then asks Apache
 * OpenNLP what language it is in and, for English, where the sentences are.
 */
@Component
public class TextAnalyzer {

    // Language detection gets slower with longer input and doesn't get much
    // better after a few thousand characters.
    private static final int LANGDETECT_CHARS = 10_000;

    private final AutoDetectParser tika = new AutoDetectParser();
    private final ThreadSafeLanguageDetectorME languages;
    private final ThreadSafeSentenceDetectorME englishSentences;

    // [start-models]
    public TextAnalyzer() throws IOException {
        // Both models come from Maven Central as ordinary jars
        // (opennlp-models-langdetect, opennlp-models-sentdetect-en), so they
        // are just classpath resources.
        languages = new ThreadSafeLanguageDetectorME(
                new LanguageDetectorModel(resource("/langdetect-183.bin")));
        englishSentences = new ThreadSafeSentenceDetectorME(
                new SentenceModel(resource("/opennlp-en-ud-ewt-sentence-1.3-2.5.4.bin")));
    }
    // [end-models]

    // [start-analyze]
    public AnalyzedDocument analyze(WarcRecord page) throws Exception {
        var meta = page.metadata();

        // Pass on what the HTTP response told us. Tika still sniffs the bytes,
        // but the declared type and charset help with short or odd pages.
        Metadata tikaMetadata = new Metadata();
        if (meta.hasHttpContentType()) {
            String contentType = meta.getHttpContentType();
            if (meta.hasHttpCharset()) {
                contentType += "; charset=" + meta.getHttpCharset();
            }
            tikaMetadata.set(TikaCoreProperties.CONTENT_TYPE_HINT, contentType);
        }

        // -1 lifts Tika's default 100k character limit. We already capped
        // the payload size when we buffered the record.
        BodyContentHandler text = new BodyContentHandler(-1);
        try (TikaInputStream in = TikaInputStream.get(page.payload())) {
            tika.parse(in, text, tikaMetadata, new ParseContext());
        }
        // Tika keeps the page's layout whitespace. For language and sentence
        // detection we want running text, so fold it into single spaces.
        String body = text.toString().replaceAll("\\s+", " ").strip();

        Language language = body.isEmpty()
                ? new Language("und", 0)
                : languages.predictLanguage(body.substring(0, Math.min(body.length(), LANGDETECT_CHARS)));

        // We only ship an English sentence model. For other languages, add the
        // matching opennlp-models-sentdetect-xx jar and pick by language.
        String[] sentences = "eng".equals(language.getLang())
                ? englishSentences.sentDetect(body)
                : new String[0];

        return new AnalyzedDocument(
                page.targetUri().orElse(null),
                page.httpStatus().orElse(null),
                tikaMetadata.get(HttpHeaders.CONTENT_TYPE),
                tikaMetadata.get(TikaCoreProperties.TITLE),
                language.getLang(),
                language.getConfidence(),
                body.length(),
                "eng".equals(language.getLang()) ? sentences.length : null,
                sentences.length > 0 ? sentences[0] : null,
                page.truncated());
    }
    // [end-analyze]

    private static InputStream resource(String name) {
        return Objects.requireNonNull(TextAnalyzer.class.getResourceAsStream(name),
                () -> "model not on the classpath: " + name);
    }
}
