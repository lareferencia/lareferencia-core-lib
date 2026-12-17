package org.lareferencia.core.task;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import com.fasterxml.jackson.databind.JsonNode;

import lombok.Getter;
import lombok.Setter;

/**
 * Describes a prototype worker that may receive safe runtime overrides.
 * Bean names remain an internal Spring concern; only the stable key is public.
 */
@Getter
@Setter
public class WorkerConfigurationDescriptor {
    /** Display metadata is kept outside the values applied to the worker's setters. */
    public record Profile(String type, String origin, String identifier, String name) { }
    private Profile profile;
    private String key;
    private String beanName;
    /** Stable result identity when several configurations share a prototype. */
    private String resultKey;
    /** Legacy setters superseded by explicit operations on this configuration only. */
    private List<String> operationProperties = List.of();
    /** Extra settings offered when creating a profile from this template. */
    private List<WorkerConfigurationProperty> copyProperties = List.of();
    private List<WorkerConfigurationProperty> properties = new ArrayList<>();

    public String resultKey() {
        return resultKey == null || resultKey.isBlank() ? beanName : resultKey;
    }

    /** Profiles may check constraints beyond the generated scalar schema before saving. */
    public void validate(JsonNode settings, Function<String, Map<String, String>> valuesByProfile) { }
}
