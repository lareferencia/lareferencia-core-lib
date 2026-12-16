package org.lareferencia.core.worker.indexing;

import java.net.URI;
import java.util.Map;
import java.util.function.Function;

import org.lareferencia.core.task.ApplicationActionPolicyException;
import org.lareferencia.core.task.WorkerConfigurationDescriptor;
import org.lareferencia.core.worker.validation.validator.FieldExpressionEvaluator;

import com.fasterxml.jackson.databind.JsonNode;

/** Settings shared by the INDEX and UNINDEX steps of one publication. */
public class SolrIndexProfile extends WorkerConfigurationDescriptor {
    @Override
    public void validate(JsonNode settings, Function<String, Map<String, String>> valuesByProfile) {
        String expression = settings.path("filterExpression").asText("");
        if (!expression.isBlank()) FieldExpressionEvaluator.compileFilter(expression);
        requireSeparateCollection(resultKey(), settings.path("solrUrl").asText(""), valuesByProfile.apply("solrUrl"));
    }

    /** A full rebuild deletes every document for this network before applying the filter. */
    static void requireSeparateCollection(String key, String url, Map<String, String> destinations) {
        URI target = collection(url);
        destinations.forEach((other, value) -> {
            if (!key.equals(other) && target.equals(collection(value))) {
                throw new ApplicationActionPolicyException("SOLR_COLLECTION_SHARED",
                        "Use a separate Solr collection. This destination belongs to " + other + ".");
            }
        });
    }

    private static URI collection(String url) {
        try {
            URI uri = URI.create(url.trim()).normalize();
            boolean https = "https".equalsIgnoreCase(uri.getScheme());
            if (uri.getHost() != null && (https || "http".equalsIgnoreCase(uri.getScheme()))
                    && uri.getQuery() == null && uri.getFragment() == null) {
                String path = uri.getPath().replaceFirst("/+$", "");
                if (path.isBlank()) throw invalidUrl();
                int port = uri.getPort() < 0 ? (https ? 443 : 80) : uri.getPort();
                return new URI(uri.getScheme(), null, uri.getHost(), port, path, null, null);
            }
        } catch (IllegalArgumentException | java.net.URISyntaxException ignored) {
            // Report the field name without echoing credentials from the URL.
        }
        throw invalidUrl();
    }

    private static ApplicationActionPolicyException invalidUrl() {
        return new ApplicationActionPolicyException("SOLR_COLLECTION_URL_INVALID",
                "solrUrl must be an absolute HTTP(S) collection URL.");
    }
}
