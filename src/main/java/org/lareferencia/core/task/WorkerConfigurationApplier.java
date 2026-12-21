package org.lareferencia.core.task;

import org.springframework.beans.BeanWrapper;
import org.springframework.beans.BeanWrapperImpl;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.JsonNode;

/** Applies the same worker properties that the management API exposes for editing. */
@Service
public class WorkerConfigurationApplier {
    private final ApplicationWorkerConfigurationService configurations;

    public WorkerConfigurationApplier(ApplicationWorkerConfigurationService configurations) { this.configurations = configurations; }

    public void apply(Object worker, String engineType, NetworkAction action, String beanName) {
        WorkerStep step = action.getSteps().stream().filter(item -> beanName.equals(item.beanName()))
                .findFirst().orElseGet(() -> action.legacyStep(beanName));
        apply(worker, engineType, step);
    }

    WorkerStep resolve(String engineType, WorkerStep step) {
        return configurations.isAvailable(engineType, step.legacyBeanName())
                ? WorkerStep.named(step.legacyBeanName()) : step;
    }

    public void apply(Object worker, String engineType, WorkerStep step) {
        String key = step.configurationKey();
        var row = configurations.require(engineType, key);
        if (!row.isAvailable() || !step.beanName().equals(row.getDefinition().path("beanName").asText())) {
            throw new ApplicationActionPolicyException("WORKER_CONFIGURATION_INVALID",
                    "Worker configuration does not match the active bean: " + key);
        }
        JsonNode properties = row.getDefinition().path("schema").path("properties");
        JsonNode values = row.getConfiguration();
        if (!properties.isObject() || !values.isObject()) {
            throw new ApplicationActionPolicyException("WORKER_CONFIGURATION_INVALID",
                    "Worker configuration schema or values are invalid: " + key);
        }

        // The shared prototype accepts every record. Only a saved string can opt Thesis into that
        // behaviour. Reject the plan before submission, leaving manual removal independent.
        if ("thesisIndexer".equals(key) && "INDEX".equals(step.operation())
                && !values.path("filterExpression").isTextual()) {
            throw new ApplicationActionPolicyException("THESIS_FILTER_REQUIRED",
                    "Review and save filterExpression in the Thesis profile before indexing. "
                    + "Use an empty string to include all valid records.");
        }

        BeanWrapper wrapper = new BeanWrapperImpl(worker);
        var fields = values.fields();
        while (fields.hasNext()) {
            var field = fields.next();
            String name = field.getKey();
            JsonNode value = field.getValue();
            if (value == null || value.isNull()) continue;
            JsonNode property = properties.path(name);
            String type = property.path("type").asText();
            if (property.isMissingNode() || !wrapper.isWritableProperty(name)
                    || !(type.equals("boolean") || type.equals("integer") || type.equals("number") || type.equals("string"))) {
                throw new ApplicationActionPolicyException("WORKER_CONFIGURATION_INVALID",
                        "Worker property is not configurable: " + key + "." + name);
            }
            wrapper.setPropertyValue(name, primitive(value, type));
        }
        if (step.operation() != null) {
            if (!(worker instanceof OperationAwareWorker target)) {
                throw new IllegalArgumentException("Worker does not support operations: " + step.beanName());
            }
            target.selectOperation(step, property -> configurations.valuesByBean(engineType, property));
        }
    }

    private Object primitive(JsonNode value, String type) {
        return switch (type) {
            case "boolean" -> value.asBoolean();
            case "integer" -> value.asLong();
            case "number" -> value.asDouble();
            default -> value.asText();
        };
    }
}
