package org.lareferencia.core.worker.indexing;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.util.ClientUtils;
import org.apache.solr.common.SolrInputDocument;

/** Replace previously public OAI records with metadata-free headers in the current Solr update. */
final class OaiDeletedHeaders {
    private static final String[] HEADER_FIELDS = {"item.id", "item.handle", "item.collections", "item.communities"};

    private OaiDeletedHeaders() { }

    static void appendTo(StringBuffer page, SolrClient client, String network, Set<String> handles)
            throws IOException, SolrServerException {
        // Keep queries bounded even when an installation overrides the worker page size.
        List<String> ids = List.copyOf(handles);
        for (int start = 0; start < ids.size(); start += 100) {
            List<String> batch = ids.subList(start, Math.min(start + 100, ids.size()));
            String terms = batch.stream().map(OaiDeletedHeaders::quoted).collect(Collectors.joining(" OR "));
            SolrQuery query = new SolrQuery("item.handle:(" + terms + ")")
                    .setFilterQueries("item.collections:" + quoted(network), "item.public:true", "-item.deleted:true")
                    .setFields(HEADER_FIELDS)
                    .setRows(batch.size());
            var response = client.query(query, SolrRequest.METHOD.POST);
            var results = response.getResults();
            var header = response.getResponseHeader();
            // Solr can also mark incomplete results as "omitted" when partial results are disabled.
            Object partial = header == null ? null : header.get("partialResults");
            if (results.getNumFound() > results.size()
                    || (partial != null && !"false".equalsIgnoreCase(partial.toString()))) {
                throw new IOException("Incomplete Solr lookup for OAI deletions in " + network);
            }

            // Filtering already deleted records keeps the original deletion date on retries.
            String now = Instant.now().truncatedTo(ChronoUnit.SECONDS).toString();
            for (var previous : results) {
                SolrInputDocument deleted = new SolrInputDocument();
                for (String field : HEADER_FIELDS) {
                    if (previous.containsKey(field)) deleted.setField(field, previous.getFieldValue(field));
                }
                deleted.setField("item.public", true);
                deleted.setField("item.deleted", true);
                deleted.setField("item.lastmodified", now);
                page.append(ClientUtils.toXML(deleted));
            }
        }
    }

    private static String quoted(String value) {
        return "\"" + ClientUtils.escapeQueryChars(value) + "\"";
    }
}
