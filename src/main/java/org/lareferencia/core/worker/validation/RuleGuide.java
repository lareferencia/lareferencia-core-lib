package org.lareferencia.core.worker.validation;

/** Localized catalog entry supplied by the rule owning the configuration schema. */
public record RuleGuide(String task, String example, String xoaiField, String usage) {
    public RuleGuide(String task, String example, String xoaiField) {
        this(task, example, xoaiField, "");
    }
}
