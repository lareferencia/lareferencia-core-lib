package org.lareferencia.core.task;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.lareferencia.core.domain.ApplicationWorkerConfiguration;
import org.lareferencia.core.worker.indexing.SolrIndexProfiles;
import org.lareferencia.core.repository.jpa.ApplicationWorkerConfigurationRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.extern.slf4j.Slf4j;

/** Owns worker parameters at installation scope; network rows never participate. */
@Service
@Slf4j
public class ApplicationWorkerConfigurationService {
    private final ApplicationWorkerConfigurationRepository repository;
    private final ObjectMapper mapper;
    private final ApplicationActionCatalogService validator;
    private final WorkerConfigurationIntrospector introspector;

    public ApplicationWorkerConfigurationService(ApplicationWorkerConfigurationRepository repository, ObjectMapper mapper,
            ApplicationActionCatalogService validator, WorkerConfigurationIntrospector introspector) { this.repository = repository; this.mapper = mapper; this.validator = validator; this.introspector = introspector; }

    @Transactional
    public void reconcile(String engineType, List<NetworkAction> actions, String updatedBy) {
        Map<String, WorkerConfigurationDescriptor> descriptors = new LinkedHashMap<>();
        Map<String, JsonNode> legacyValues = new LinkedHashMap<>();
        actions.forEach(action -> {
            JsonNode workers = validator.require(engineType, action.getName()).getConfiguration().path("workers");
            action.getSteps().forEach(step -> {
                String key = step.configurationKey();
                WorkerConfigurationDescriptor descriptor = descriptors.computeIfAbsent(key,
                        ignored -> introspector.describe(key, step.beanName(), step.configuration()));
                if (!descriptor.getBeanName().equals(step.beanName())) {
                    throw new IllegalStateException("Duplicate worker configuration key '" + key + "'");
                }
                if (workers.path(key).isObject()) legacyValues.putIfAbsent(key, workers.path(key));
                String legacy = step.legacyBeanName();
                if (legacy != null && workers.path(legacy).isObject()) legacyValues.put(legacy, workers.path(legacy));
            });
        });
        List<ApplicationWorkerConfiguration> existing = repository.findAllByEngineTypeOrderByWorkerKeyAsc(engineType);
        preserveDistinctWorkers(engineType, actions, descriptors, legacyValues, existing);
        existing.forEach(row -> row.setAvailable(false)); repository.saveAll(existing);
        OffsetDateTime now = OffsetDateTime.now();
        descriptors.forEach((key, descriptor) -> {
            ApplicationWorkerConfiguration row = repository.findByEngineTypeAndWorkerKey(engineType, key)
                    .orElseGet(ApplicationWorkerConfiguration::new);
            if (row.getId() == null) {
                row.setEngineType(engineType); row.setWorkerKey(key);
                JsonNode migrated = legacyValues.get(key);
                row.setConfiguration(migrated != null ? migrated.deepCopy() : defaults(descriptor));
            }
            row.setAvailable(true); row.setDefinition(definition(descriptor)); row.setLastSeenAt(now); row.setUpdatedBy(updatedBy);
            if (row.getConfiguration() != null && row.getConfiguration().isObject()) {
                // Explicit steps own their operation flags. Name-only XML retains its editable setters.
                ObjectNode configuration = (ObjectNode) row.getConfiguration().deepCopy();
                descriptor.getOperationProperties().forEach(configuration::remove);
                // Older introspection accidentally persisted Spring proxy settings as worker parameters.
                WorkerConfigurationIntrospector.PROXY_PROPERTIES.forEach(name -> {
                    if (!row.getDefinition().path("schema").path("properties").has(name)) configuration.remove(name);
                });
                row.setConfiguration(configuration);
            }
            validator.validateConfiguration(row.getDefinition().path("schema"), row.getConfiguration());
            repository.save(row);
        });
    }

    /**
     * Do not silently redirect an existing operation to a different target. Once the operator
     * aligns both configurations, normal reconciliation archives the old row permanently.
     */
    private void preserveDistinctWorkers(String engineType, List<NetworkAction> actions,
            Map<String, WorkerConfigurationDescriptor> descriptors, Map<String, JsonNode> migrated,
            List<ApplicationWorkerConfiguration> existing) {
        Map<String, JsonNode> saved = new LinkedHashMap<>(migrated);
        existing.forEach(row -> {
            if (row.isAvailable()) saved.put(row.getWorkerKey(), row.getConfiguration());
        });
        for (NetworkAction action : actions) {
            var steps = action.getSteps();
            for (int position = 0; position < steps.size(); position++) {
                WorkerStep step = steps.get(position);
                String legacy = step.legacyBeanName();
                if (legacy == null || !saved.containsKey(legacy)) continue;
                var previous = introspector.describe(legacy, legacy, null);
                var shared = descriptors.get(step.configurationKey());
                var before = effectiveSettings(previous, saved.get(legacy));
                var after = effectiveSettings(shared, saved.get(step.configurationKey()));
                var differences = step.matchProperties().stream()
                        .filter(name -> !before.hasNonNull(name) || !after.hasNonNull(name)
                                || !before.get(name).asText().equals(after.get(name).asText()))
                        .toList();
                if (!differences.isEmpty()) {
                    descriptors.putIfAbsent(legacy, previous);
                    validator.showLegacyWorker(engineType, action.getName(), position, legacy);
                    log.warn("Keeping {} for {}. Align {} with {} and refresh the action catalogue to merge.",
                            legacy, action.getName(), differences, step.configurationKey());
                }
            }
        }
    }

    private ObjectNode effectiveSettings(WorkerConfigurationDescriptor descriptor, JsonNode saved) {
        ObjectNode result = defaults(descriptor);
        if (saved != null) saved.fields().forEachRemaining(field -> {
            if (!field.getValue().isNull()) result.set(field.getKey(), field.getValue());
        });
        return result;
    }

    @Transactional(readOnly = true)
    public boolean isAvailable(String engineType, String key) {
        return repository.findByEngineTypeAndWorkerKey(engineType, key)
                .filter(ApplicationWorkerConfiguration::isAvailable).isPresent();
    }

    @Transactional(readOnly = true)
    public Map<String, String> valuesByBean(String engineType, String property) {
        return profileValues(engineType, property, null);
    }

    private Map<String, String> profileValues(String engineType, String property, String beanName) {
        Map<String, String> values = new LinkedHashMap<>();
        for (var row : list(engineType)) {
            if (!row.isAvailable()) continue;
            JsonNode definition = row.getDefinition();
            if (beanName != null && !beanName.equals(definition.path("beanName").asText())) continue;
            JsonNode value = row.getConfiguration().path(property);
            if (value.isMissingNode()) value = definition.path("schema").path("properties").path(property).path("default");
            String identity = definition.path("resultKey").asText(definition.path("beanName").asText());
            if (!value.isNull() && value.isValueNode()) values.put(identity, value.asText());
        }
        return values;
    }

    @Transactional(readOnly = true) public List<ApplicationWorkerConfiguration> list(String engineType) { return repository.findAllByEngineTypeOrderByWorkerKeyAsc(engineType); }
    @Transactional(readOnly = true) public ApplicationWorkerConfiguration require(String engineType, String key) {
        return repository.findByEngineTypeAndWorkerKey(engineType, key).orElseThrow(() -> new ApplicationActionPolicyException("WORKER_CONFIGURATION_NOT_FOUND", "Worker configuration '" + key + "' was not found"));
    }
    @Transactional(readOnly = true) public JsonNode configuration(String engineType, String key) { return require(engineType, key).getConfiguration().deepCopy(); }
    @Transactional public ApplicationWorkerConfiguration replace(String engineType, String key, JsonNode configuration, String updatedBy) {
        ApplicationWorkerConfiguration row = require(engineType, key);
        if (!row.isAvailable()) throw new ApplicationActionPolicyException("WORKER_CONFIGURATION_UNAVAILABLE", "Unavailable worker configuration cannot be updated");
        return saveSettings(row, configuration, updatedBy);
    }

    @Transactional
    public void deleteUnavailable(String engineType, String key) {
        // Keep the availability check and removal together even if the catalog is refreshed.
        var row = repository.findForUpdateByEngineTypeAndWorkerKey(engineType, key)
                .orElseThrow(() -> new ApplicationActionPolicyException("WORKER_CONFIGURATION_NOT_FOUND",
                        "Worker configuration '" + key + "' was not found"));
        if (row.isAvailable() || row.getDefinition().hasNonNull("profile")) {
            throw new ApplicationActionPolicyException("WORKER_CONFIGURATION_PROTECTED",
                    "Only unavailable workers without an indexing profile can be removed");
        }
        repository.delete(row);
    }

    /** Register a new identity or rename a profile without changing other workers or their audit fields. */
    @Transactional
    public ApplicationWorkerConfiguration saveProfile(String engineType, WorkerConfigurationDescriptor profile,
            JsonNode settings, String updatedBy) {
        var descriptor = introspector.describe(profile.getKey(), profile.getBeanName(), profile);
        var row = repository.findByEngineTypeAndWorkerKey(engineType, profile.getKey())
                .orElseGet(ApplicationWorkerConfiguration::new);
        // Only new profiles inherit defaults. Never repair a missing saved filter implicitly.
        if (row.getConfiguration() == null) row.setConfiguration(defaults(descriptor));
        row.setEngineType(engineType);
        row.setWorkerKey(profile.getKey());
        row.setDefinition(definition(descriptor));
        row.setAvailable(true);
        row.setLastSeenAt(OffsetDateTime.now());
        return saveSettings(row, settings, updatedBy);
    }

    /** Both endpoints validate the complete profile. Other workers still replace their settings. */
    private ApplicationWorkerConfiguration saveSettings(ApplicationWorkerConfiguration row, JsonNode settings, String updatedBy) {
        JsonNode definition = row.getDefinition();
        if (SolrIndexProfiles.isProfile(definition) && settings instanceof ObjectNode changes) {
            // Profile fields are scalar. Preserve omitted keys and let validation reject explicit nulls.
            ObjectNode merged = row.getConfiguration().deepCopy();
            settings = merged.setAll(changes);
        }
        validator.validateConfiguration(definition.path("schema"), settings);
        if (SolrIndexProfiles.isCustom(definition)) {
            // Check every destination that the shared indexer checks when it starts.
            introspector.customProfile(row).validate(settings, property -> valuesByBean(row.getEngineType(), property));
        } else {
            String bean = definition.path("beanName").asText();
            introspector.validate(row.getWorkerKey(), settings, property -> profileValues(row.getEngineType(), property, bean));
        }
        row.setConfiguration(settings.deepCopy());
        row.setUpdatedBy(updatedBy);
        return repository.save(row);
    }

    private ObjectNode defaults(WorkerConfigurationDescriptor descriptor) {
        ObjectNode result = mapper.createObjectNode();
        descriptor.getProperties().forEach(property -> {
            if (property.getDefaultValue() == null) return;
            switch (property.getType()) {
                case "boolean" -> result.put(property.getName(), Boolean.parseBoolean(property.getDefaultValue()));
                case "integer" -> result.put(property.getName(), Long.parseLong(property.getDefaultValue()));
                case "number" -> result.put(property.getName(), Double.parseDouble(property.getDefaultValue()));
                default -> result.put(property.getName(), property.getDefaultValue());
            }
        });
        return result;
    }
    private ObjectNode definition(WorkerConfigurationDescriptor descriptor) {
        ObjectNode result = mapper.createObjectNode(); result.put("key", descriptor.getKey()); result.put("beanName", descriptor.getBeanName());
        if (descriptor.getProfile() != null) result.set("profile", mapper.valueToTree(descriptor.getProfile()));
        if (descriptor.getResultKey() != null) result.put("resultKey", descriptor.getResultKey());
        ObjectNode schema = result.putObject("schema"); schema.put("type", "object"); schema.put("additionalProperties", false);
        schema.set("properties", propertySchemas(descriptor.getProperties()));
        if (!descriptor.getCopyProperties().isEmpty()) {
            result.set("copyProperties", propertySchemas(descriptor.getCopyProperties()));
        }
        return result;
    }

    private ObjectNode propertySchemas(List<WorkerConfigurationProperty> fields) {
        ObjectNode properties = mapper.createObjectNode();
        fields.forEach(property -> {
            ObjectNode p = properties.putObject(property.getName()); p.put("type", property.getType()); p.put("title", property.getDescription());
            if (property.getDefaultValue() == null) return;
            switch (property.getType()) {
                case "boolean" -> p.put("default", Boolean.parseBoolean(property.getDefaultValue()));
                case "integer" -> p.put("default", Long.parseLong(property.getDefaultValue()));
                case "number" -> p.put("default", Double.parseDouble(property.getDefaultValue()));
                default -> p.put("default", property.getDefaultValue());
            }
        });
        return properties;
    }
}
