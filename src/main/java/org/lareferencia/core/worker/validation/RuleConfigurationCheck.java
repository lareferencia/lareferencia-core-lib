package org.lareferencia.core.worker.validation;

/** Checks settings after deserialization and assignment of the profile quantifier. */
public interface RuleConfigurationCheck {
    default void validateConfiguration() {
        // Rules can override this hook for constraints spanning multiple settings.
    }
}
