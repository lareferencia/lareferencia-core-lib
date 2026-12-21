package org.lareferencia.core.service.validation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import org.junit.jupiter.api.Test;
import org.lareferencia.core.domain.Validator;
import org.lareferencia.core.domain.ValidatorRule;
import org.lareferencia.core.worker.validation.QuantifierValues;

class ValidatorFingerprintServiceTest {

    private final ValidatorFingerprintService service = new ValidatorFingerprintService();

    @Test
    void invalidatesDirectOnlyResultsEvenForTransformationOnlyNetworks() {
        // The v2 engine included this fingerprint in pipelines without a validator.
        String directOnly = "be8d77e865ea74567b1a3e56034cdf8748af8212665544df77803c81c0d068b4";
        assertNotEquals(directOnly, service.fingerprint(null).getHash());
    }

    @Test
    void ignoresJsonWhitespaceObjectOrderAndRuleCollectionOrder() {
        Validator first = validator(rule(2L, true, "{ \"kind\": \"field\", \"paths\": [\"dc:title\"] }"),
                rule(1L, false, "{\"options\": {\"b\":2,\"a\":1},\"kind\":\"content\"}"));
        Validator second = validator(rule(1L, false, "{\"kind\":\"content\",\"options\":{\"a\":1,\"b\":2}}"),
                rule(2L, true, "{\"paths\":[\"dc:title\"],\"kind\":\"field\"}"));

        assertEquals(service.fingerprint(first).getHash(), service.fingerprint(second).getHash());
    }

    @Test
    void changesWhenEffectiveRuleSettingsChangeAndHasStableNoValidatorValue() {
        Validator baseline = validator(rule(1L, false, "{\"kind\":\"field\"}"));
        Validator mandatoryChanged = validator(rule(1L, true, "{\"kind\":\"field\"}"));

        assertNotEquals(service.fingerprint(baseline).getHash(), service.fingerprint(mandatoryChanged).getHash());
        assertEquals(service.fingerprint(null).getHash(), service.fingerprint(null).getHash());
    }

    @Test
    void pipelineChangesForEitherTransformerAndDiagnoseMode() {
        var network = new org.lareferencia.core.domain.Network();
        String baseline = service.fingerprintNetwork(network).getHash();
        var transformer = new org.lareferencia.core.domain.Transformer();
        var rule = new org.lareferencia.core.domain.TransformerRule();
        rule.setRunorder(1); rule.setJsonserialization("{\"value\":\"one\"}");
        transformer.getRules().add(rule); network.setTransformer(transformer);
        String primary = service.fingerprintNetwork(network).getHash();
        assertNotEquals(baseline, primary);
        network.setTransformer(null); network.setSecondaryTransformer(transformer);
        assertNotEquals(primary, service.fingerprintNetwork(network).getHash());
        assertNotEquals(service.fingerprintNetwork(network, false).getHash(), service.fingerprintNetwork(network, true).getHash());
        String previous = service.fingerprintNetwork(network).getHash();
        rule.setJsonserialization("{\"value\":\"two\"}");
        assertNotEquals(previous, service.fingerprintNetwork(network).getHash());
    }

    private Validator validator(ValidatorRule... rules) {
        Validator validator = new Validator();
        for (ValidatorRule rule : rules) {
            validator.getRules().add(rule);
        }
        return validator;
    }

    private ValidatorRule rule(Long id, boolean mandatory, String json) {
        ValidatorRule rule = new ValidatorRule();
        rule.setId(id);
        rule.setMandatory(mandatory);
        rule.setQuantifier(QuantifierValues.ONE_OR_MORE);
        rule.setJsonserialization(json);
        return rule;
    }
}
