package org.lareferencia.core.worker.indexing;

import java.net.URI;
import java.util.Map;
import java.util.stream.Stream;
import java.util.function.Function;

import org.lareferencia.core.task.ApplicationActionPolicyException;
import org.lareferencia.core.task.WorkerConfigurationDescriptor;
import org.lareferencia.core.task.WorkerConfigurationProperty;
import org.lareferencia.core.worker.validation.validator.FieldExpressionEvaluator;

import com.fasterxml.jackson.databind.JsonNode;

/** Settings shared by the INDEX and UNINDEX steps of one publication. */
public class SolrIndexProfile extends WorkerConfigurationDescriptor {
    public SolrIndexProfile() {
        setProfile(new Profile("SOLR_INDEX", "SYSTEM", null, null));
    }

    /** Copies only the trusted prototype and its editable schema, never an XML action or its policy. */
    public SolrIndexProfile custom(String identifier, String name) {
        var profile = new SolrIndexProfile();
        profile.setKey(identifier + "Indexer");
        profile.setResultKey(profile.getKey() + "Worker");
        profile.setBeanName(getBeanName());
        profile.setOperationProperties(getOperationProperties());
        // Never advertise the system collection as a default for a different publication.
        profile.setProperties(Stream.concat(getProperties().stream(), getCopyProperties().stream()).map(property -> {
            if (!"solrUrl".equals(property.getName())) return property;
            var url = new WorkerConfigurationProperty();
            url.setName(property.getName());
            url.setDescription(property.getDescription());
            return url;
        }).toList());
        profile.setProfile(new Profile("SOLR_INDEX", "ADMIN", identifier, name));
        return profile;
    }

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
