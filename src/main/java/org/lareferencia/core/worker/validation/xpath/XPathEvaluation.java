package org.lareferencia.core.worker.validation.xpath;

import java.util.List;

/** Raw expression results for the preview. A null value means that expression was not evaluated. */
public record XPathEvaluation(Boolean condition, Boolean booleanValue, Integer nodeCount, List<String> sample) {
    public XPathEvaluation {
        sample = List.copyOf(sample);
    }
}
