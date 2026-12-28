package org.lareferencia.core.worker.indexing;

import java.util.List;
import java.util.Locale;

import org.lareferencia.core.domain.ApplicationWorkerConfiguration;
import org.lareferencia.core.repository.jpa.ApplicationWorkerConfigurationRepository;
import org.lareferencia.core.task.ApplicationActionPolicyException;
import org.lareferencia.core.task.NetworkAction;
import org.lareferencia.core.task.WorkerStep;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.JsonNode;

/** Rebuilds the two legacy steps from a saved identity and the installation's XML prototype. */
@Component
public class SolrIndexProfiles {
    private final ObjectProvider<SolrIndexProfile> frontend;
    private final ApplicationWorkerConfigurationRepository workers;

    public SolrIndexProfiles(@Qualifier("frontendIndexerConfiguration") ObjectProvider<SolrIndexProfile> frontend,
            ApplicationWorkerConfigurationRepository workers) {
        this.frontend = frontend;
        this.workers = workers;
    }

    public static boolean isProfile(JsonNode definition) {
        return "SOLR_INDEX".equals(definition.path("profile").path("type").asText());
    }

    public static boolean isCustom(JsonNode definition) {
        return isProfile(definition) && "ADMIN".equals(definition.path("profile").path("origin").asText());
    }

    public SolrIndexProfile custom(String identifier, String name) {
        var template = frontend.getIfAvailable();
        if (template == null) {
            throw new ApplicationActionPolicyException("INDEX_PROFILE_UNAVAILABLE", "Frontend template is unavailable.");
        }
        if (identifier == null || !identifier.matches("[a-z][a-z0-9_]{0,39}")
                || name == null || name.isBlank() || name.length() > 100) {
            throw new ApplicationActionPolicyException("INDEX_PROFILE_INVALID", "Invalid profile identifier or name.");
        }
        return template.custom(identifier, name.strip());
    }

    public SolrIndexProfile restore(ApplicationWorkerConfiguration row) {
        var metadata = row.getDefinition().path("profile");
        var profile = custom(metadata.path("identifier").asText(), metadata.path("name").asText());
        if (!row.getWorkerKey().equals(profile.getKey())) {
            throw new ApplicationActionPolicyException("INDEX_PROFILE_INVALID", "Saved profile key does not match.");
        }
        return profile;
    }

    public List<NetworkAction> discover() {
        if (frontend.getIfAvailable() == null) return List.of();
        // Include previously unavailable profiles when the installation restores the XML template.
        return workers.findAllByEngineTypeOrderByWorkerKeyAsc("legacy").stream()
                .filter(row -> isCustom(row.getDefinition()))
                .flatMap(row -> actions(restore(row)).stream()).toList();
    }

    public List<NetworkAction> actions(SolrIndexProfile profile) {
        String prefix = profile.getProfile().identifier().toUpperCase(Locale.ROOT);
        String name = profile.getProfile().name();
        var index = action(profile, "INDEX", prefix + "_INDEXING_ACTION", "Index · " + name);
        index.setIncremental(true);
        index.setRunOnSchedule(true);
        var remove = action(profile, "UNINDEX", prefix + "_DELETE_ACTION", "Unindex · " + name);
        remove.setManualOnly(true);
        return List.of(index, remove);
    }

    private NetworkAction action(SolrIndexProfile profile, String operation, String key, String description) {
        var action = new NetworkAction();
        action.setName(key);
        action.setDescription(description);
        action.setProfileAction(new NetworkAction.ProfileAction(operation, profile.getProfile().name()));
        action.setEnabledByDefault(false);
        action.setSteps(List.of(new WorkerStep(profile, operation)));
        return action;
    }
}
