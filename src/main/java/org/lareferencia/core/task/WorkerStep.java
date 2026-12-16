package org.lareferencia.core.task;

import java.util.List;

/** An action selects an operation on a configured prototype. The configuration can be shared. */
public record WorkerStep(WorkerConfigurationDescriptor configuration, String operation,
        String legacyBeanName, List<String> matchProperties) {
    public WorkerStep {
        if (configuration.getBeanName() == null || configuration.getBeanName().isBlank()) {
            throw new IllegalArgumentException("Worker bean name is required");
        }
        if (operation != null && operation.isBlank()) throw new IllegalArgumentException("Empty worker operation");
        matchProperties = List.copyOf(matchProperties);
        if (legacyBeanName != null && matchProperties.isEmpty()) {
            throw new IllegalArgumentException("Declare which properties must match before merging " + legacyBeanName);
        }
    }

    public WorkerStep(WorkerConfigurationDescriptor configuration, String operation) {
        this(configuration, operation, null, List.of());
    }

    /** Name-only actions delegate their behaviour entirely to the original bean settings. */
    public static WorkerStep named(String beanName) {
        var descriptor = new WorkerConfigurationDescriptor();
        descriptor.setBeanName(beanName);
        return new WorkerStep(descriptor, null);
    }

    public String beanName() { return configuration.getBeanName(); }

    public String configurationKey() {
        String key = configuration.getKey();
        return key == null || key.isBlank() ? beanName() : key;
    }
}
