package org.lareferencia.core.task;

import java.util.Map;
import java.util.function.Function;

/** Optional capability. Operations are supplied by the action, never by editable worker settings. */
public interface OperationAwareWorker {
    default void selectOperation(WorkerStep step, Function<String, Map<String, String>> valuesByProfile) {
        selectOperation(step.operation(), valuesByProfile);
    }

    /** Related worker settings are looked up lazily, by property name, only when needed. */
    void selectOperation(String operation, Function<String, Map<String, String>> valuesByBean);
}
