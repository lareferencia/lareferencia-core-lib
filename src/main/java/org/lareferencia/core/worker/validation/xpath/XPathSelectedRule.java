package org.lareferencia.core.worker.validation.xpath;

/** A rule whose input occurrences are selected by XPath on the record DOM. */
public interface XPathSelectedRule {
    XPathOccurrenceSelector getSelector();
}
