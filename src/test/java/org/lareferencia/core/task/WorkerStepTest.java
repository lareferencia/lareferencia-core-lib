package org.lareferencia.core.task;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.lareferencia.core.domain.ApplicationWorkerConfiguration;

import com.fasterxml.jackson.databind.ObjectMapper;

class WorkerStepTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final WorkerConfigurationDescriptor settings = new WorkerConfigurationDescriptor();
    private final WorkerConfigurationApplier applier;

    WorkerStepTest() {
        settings.setBeanName("sampleWorker");
        settings.setKey("sample");
        var row = new ApplicationWorkerConfiguration();
        row.setAvailable(true);
        var definition = mapper.createObjectNode().put("beanName", settings.getBeanName());
        definition.putObject("schema").putObject("properties").putObject("target").put("type", "string");
        row.setDefinition(definition);
        row.setConfiguration(mapper.createObjectNode().put("target", "configured"));
        var configurations = mock(ApplicationWorkerConfigurationService.class);
        when(configurations.require("legacy", "sample")).thenReturn(row);
        applier = new WorkerConfigurationApplier(configurations);
    }

    @Test
    void operationsShareSettingsButRemainLocalToEachPrototype() {
        var action = new NetworkAction();
        action.setSteps(List.of(new WorkerStep(settings, "OPEN"), new WorkerStep(settings, "CLOSE")));
        var first = new SampleWorker();
        var second = new SampleWorker();
        applier.apply(first, "legacy", action.getSteps().get(0));
        applier.apply(second, "legacy", action.getSteps().get(1));
        assertEquals("OPEN configured", first.result);
        assertEquals("CLOSE configured", second.result);
        var dto = mapper.valueToTree(action);
        assertFalse(dto.has("steps"));
        assertEquals(List.of("sampleWorker", "sampleWorker"), mapper.convertValue(dto.path("workers"), List.class));
    }

    @Test
    void nameOnlyActionsKeepTheConfiguredBehaviour() {
        var action = new NetworkAction();
        action.getWorkers().add("sampleWorker");
        action.getWorkerConfigurations().add(settings);
        var worker = new SampleWorker();
        applier.apply(worker, "legacy", action.getSteps().get(0));
        assertEquals("configured", worker.target);
        assertEquals("default", worker.result);
    }

    @Test
    void invalidStepsCannotSilentlyRunTheDefaultOperation() {
        var action = new NetworkAction();
        action.getWorkers().add("sampleWorker");
        action.setSteps(List.of(new WorkerStep(settings, "OPEN")));
        assertThrows(IllegalStateException.class, action::getSteps);
        assertThrows(IllegalArgumentException.class, () -> new WorkerStep(settings, " "));
        assertThrows(IllegalArgumentException.class, () -> new WorkerStep(settings, "OPEN", "old", List.of()));
        assertThrows(IllegalArgumentException.class, () ->
                applier.apply(new LegacyWorker(), "legacy", new WorkerStep(settings, "OPEN")));
    }

    static class LegacyWorker {
        String target;
        public void setTarget(String target) { this.target = target; }
    }

    static class SampleWorker extends LegacyWorker implements OperationAwareWorker {
        String result = "default";

        @Override
        public void selectOperation(String operation, Function<String, Map<String, String>> valuesByBean) {
            result = operation + " " + target;
        }
    }
}
