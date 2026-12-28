package org.lareferencia.core.export;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class XoaiExportMappingTest {
    static final String XML = """
            <metadata xmlns="http://www.lyncode.com/xoai">
              <element name="dc"><element name="title">
                <element name="none"><field name="value"> Title </field><field name="language">en</field></element>
                <element name="alternative"><field name="value">Outro</field><field name="language">pt</field></element>
              </element><element name="identifier"><field name="value">parent</field>
                <element name="dark"><field name="value">ark:/123</field></element>
                <element name="uri"><field name="value">ark:/123</field></element>
              </element><element name="count"><field name="value">123456789012345678901234567890</field></element>
              <element name="flag"><field name="value">true</field></element></element>
            </metadata>
            """;
    static String spec(String fields) { return "{\"specVersion\":1,\"name\":\"test\",\"version\":\"1\",\"inputSchema\":\"xoai\",\"fields\":" + fields + "}"; }
    static XoaiExportMapping mapping(String fields) throws Exception { return new XoaiExportMapping(ExportJson.JSON.readTree(spec(fields))); }
    @Test void groupedOccurrencesKeepLanguagesAndWildcardExcludesParent() throws Exception {
        var mapping = mapping("""
                {"titles":{"forEach":"dc.title.*","fields":{
                   "text":{"select":":value","type":"string","many":false,"normalize":["trim"]},
                   "language":{"select":":language","type":"string","many":false}}},
                 "ids":{"select":"dc.identifier.*","type":"string","unique":true},
                 "dark":{"select":"dc.identifier.dark","type":"string","many":false},
                 "missing":{"select":"dc.missing","type":"string"},
                 "omitted":{"select":"dc.missing","type":"string","many":false},
                 "number":{"select":"dc.count","type":"integer","many":false},
                 "flag":{"select":"dc.flag","type":"boolean","many":false}}
                """);
        var data = mapping.project(XML);
        assertEquals("Title", data.at("/titles/0/text").asText());
        assertEquals("pt", data.at("/titles/1/language").asText());
        assertEquals(1, data.path("ids").size());
        assertEquals("ark:/123", data.path("dark").asText());
        assertEquals(0, data.path("missing").size()); assertFalse(data.has("omitted"));
        assertEquals("123456789012345678901234567890", data.path("number").asText());
        assertTrue(data.path("flag").asBoolean());
        assertEquals(data, mapping.project(XML.replace(" xmlns=\"http://www.lyncode.com/xoai\"", "")));
    }

    @Test void longSelectorListsKeepDocumentOrderAndDeduplicateOverlaps() throws Exception {
        var specification = (ObjectNode) ExportJson.JSON.readTree(spec("""
            {"ids":{"fields":{"value":{"select":":value","type":"string","many":false}}}}
            """));
        var selectors = specification.withObject("/fields/ids").putArray("forEach");
        selectors.add("dc.identifier.uri");
        for (int i = 0; i < 80; i++) selectors.add("dc.identifier.unused" + i);
        selectors.add("dc.identifier.*");
        selectors.add("dc.identifier");

        assertEquals(ExportJson.JSON.readTree("""
            [{"value":"parent"},{"value":"ark:/123"},{"value":"ark:/123"}]
            """), new XoaiExportMapping(specification).project(XML).path("ids"));
    }

    @Test void simpleSelectUnionsNodesBeforeValueDeduplicationAndCardinality() throws Exception {
        var projection = mapping("""
            {"all":{"select":["dc.identifier.uri","dc.identifier.*","dc.identifier"],"type":"string"},
             "unique":{"select":["dc.identifier.*","dc.identifier"],"type":"string","unique":true},
             "one":{"select":["dc.missing","dc.identifier.dark"],"type":"string","many":false}}
            """);
        var result = projection.project(XML);
        assertEquals(ExportJson.JSON.readTree("[\"parent\",\"ark:/123\",\"ark:/123\"]"), result.get("all"));
        assertEquals(ExportJson.JSON.readTree("[\"parent\",\"ark:/123\"]"), result.get("unique"));
        assertEquals("ark:/123", result.get("one").textValue());

        var scalar = mapping("""
            {"x":{"select":["dc.identifier","dc.identifier.dark"],"type":"string","many":false}}
            """);
        assertThrows(IllegalArgumentException.class, () -> scalar.project(XML));
    }

    @Test void selectListsValidateEachPathInItsContext() throws Exception {
        for (String invalid : java.util.List.of("[]", "[\"dc.title\",\"dc.title\"]",
                "[\"dc.title\",42]", "[\"dc.title\",\"bad/selector\"]")) {
            assertThrows(IllegalArgumentException.class,
                    () -> mapping("{\"x\":{\"select\":" + invalid + ",\"type\":\"string\"}}"), invalid);
        }
        String groups = """
            {"titles":{"forEach":"dc.title.*","occurrenceStart":"value",
                       "fields":{"details":{"select":[":language",":value"],"type":"string"}}}}
            """;
        assertEquals(ExportJson.JSON.readTree("[\" Title \",\"en\"]"),
                mapping(groups).project(XML).at("/titles/0/details"));
        assertThrows(IllegalArgumentException.class, () -> mapping(groups.replace(":language", "child:language")));
    }

    @Test void invalidMappingsAndRecordErrorsAreDistinct() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> mapping("{\"x\":{\"select\":\"dc.'bad\",\"type\":\"string\"}}"));
        assertThrows(IllegalArgumentException.class, () -> mapping("{\"x\":{\"select\":\"dc.title\",\"type\":\"decimal\"}}"));
        assertThrows(IllegalArgumentException.class, () -> mapping("{\"x\":{\"select\":\"dc.title\",\"type\":\"string\",\"typo\":1}}"));
        var scalar = mapping("{\"x\":{\"select\":\"dc.title.*\",\"type\":\"string\",\"many\":false}}");
        assertThrows(IllegalArgumentException.class, () -> scalar.project(XML));
        assertThrows(IllegalArgumentException.class, () -> mapping("{\"x\":{\"select\":\"dc.title.*\",\"type\":\"boolean\"}}").project(XML));
        assertThrows(Exception.class, () -> scalar.project("<!DOCTYPE metadata [<!ENTITY e SYSTEM 'file:///etc/passwd'>]><metadata>&e;</metadata>"));
        assertThrows(IllegalArgumentException.class, () -> scalar.project("<record/>"));
        assertThrows(IllegalArgumentException.class, () -> mapping("{\"x\":{\"select\":\"dc.title\",\"type\":\"string\",\"maxLength\":-1}}"));
    }

    @Test void maxLengthSkipsOversizedValuesAfterNormalizationAndCountsUnicodeCodePoints() throws Exception {
        var projection = mapping("""
            {"rights":{"select":"dc.rights.*","type":"string","normalize":["trim"],"maxLength":8}}
            """);
        String xml = """
            <metadata xmlns="http://www.lyncode.com/xoai"><element name="dc"><element name="rights">
            <element name="license"><field name="value">  CC BY  </field></element>
            <element name="text"><field name="value">This is a very long copyright text</field></element>
            <element name="unicode"><field name="value">😀😀😀😀😀😀😀😀😀</field></element>
            </element></element></metadata>
            """;
        var rights = projection.project(xml).path("rights");
        assertEquals(1, rights.size());
        assertEquals("CC BY", rights.get(0).asText());
    }
    @Test void literalPrefixesFilterNormalizedValuesBeforeScalarCardinality() throws Exception {
        var projection = mapping("""
            {"title":{"select":"dc.title.*","type":"string","normalize":["trim"],"excludePrefixes":["tI"],"many":false},
             "ids":{"select":"dc.identifier.*","type":"string","excludePrefixes":["a","unrelated"]},
             "missing":{"select":"dc.identifier.*","type":"string","excludePrefixes":["ark:"],"many":false},
             "literal":{"select":"dc.identifier.dark","type":"string","excludePrefixes":["ark.*"],"many":false}}
            """);
        assertEquals(ExportJson.JSON.readTree("""
            {"title":"Outro","ids":[],"literal":"ark:/123"}
            """), projection.project(XML));
    }

    @Test void rejectsInvalidPrefixFilters() {
        for (String options : java.util.List.of(
                "\"type\":\"integer\",\"excludePrefixes\":[\"1\"]",
                "\"type\":\"string\",\"excludePrefixes\":\"a\"",
                "\"type\":\"string\",\"excludePrefixes\":[]",
                "\"type\":\"string\",\"excludePrefixes\":[42]",
                "\"type\":\"string\",\"excludePrefixes\":[\"  \"]",
                "\"type\":\"string\",\"prefixDelimiters\":\"/\"",
                "\"type\":\"string\",\"excludePrefixes\":[\"a\"],\"prefixDelimiters\":\"\"")) {
            assertThrows(IllegalArgumentException.class, () -> mapping("{\"x\":{\"select\":\"dc.title\"," + options + "}}"), options);
        }
    }

    @Test void unnamedFieldsMatchValueSelectorsAndStartOccurrences() throws Exception {
        var projection = mapping("""
            {"flat":{"select":"dc.subject.*:value","type":"string"},
             "groups":{"forEach":"dc.subject.*","occurrenceStart":"value","fields":{
               "value":{"select":":value","type":"string","many":false},
               "language":{"select":":language","type":"string","many":false}}}}
            """);
        var result = projection.project("""
            <metadata xmlns="http://www.lyncode.com/xoai"><element name="dc"><element name="subject"><element name="pt">
            <field>ANARQUISMO</field><field name="language">por</field>
            <field name="value">SINDICALISMO</field><field name="language">spa</field>
            <field></field></element></element></element></metadata>
            """);
        assertEquals(3, result.path("flat").size());
        assertEquals("ANARQUISMO", result.at("/groups/0/value").asText());
        assertEquals("por", result.at("/groups/0/language").asText());
        assertEquals("SINDICALISMO", result.at("/groups/1/value").asText());
        assertEquals("spa", result.at("/groups/1/language").asText());
        assertEquals("", result.at("/groups/2/value").asText());
        assertEquals(3, result.path("groups").size());
    }

    @Test void sequentialOccurrencesKeepAttributesWithTheirOwnValue() throws Exception {
        var mapping = mapping("""
            {"titles":{"forEach":"dc.title.*","occurrenceStart":"value","fields":{
              "value":{"select":":value","type":"string","many":false},
              "language":{"select":":language","type":"string","many":false},
              "scheme":{"select":":scheme","type":"string","many":false}}}}
            """);
        String xml = """
            <metadata xmlns="http://www.lyncode.com/xoai"><element name="dc"><element name="title"><element name="none">
            <field name="value">Español</field><field name="language">spa</field><field name="scheme">custom</field>
            <field name="value">English</field><field name="language">eng</field><field name="value"></field>
            </element></element></element></metadata>
            """;
        var data = mapping.project(xml);
        assertEquals(3, data.path("titles").size());
        assertEquals("spa", data.at("/titles/0/language").asText());
        assertEquals("custom", data.at("/titles/0/scheme").asText());
        assertEquals("eng", data.at("/titles/1/language").asText());
        assertFalse(data.path("titles").get(1).has("scheme"));
        assertEquals("", data.at("/titles/2/value").asText());
        assertFalse(data.path("titles").get(2).has("language"));
        assertThrows(IllegalArgumentException.class, () -> mapping.project(xml.replace(
            "<field name=\"value\">Español</field>", "<field name=\"language\">unknown</field>")));
        assertThrows(IllegalArgumentException.class, () -> mapping.project(xml.replace(
            "<field name=\"language\">eng</field>", "<field name=\"language\">eng</field><field name=\"language\">spa</field>")));
        assertThrows(IllegalArgumentException.class, () -> mapping("""
            {"x":{"forEach":"dc.title.*","occurrenceStart":"value","fields":{
               "bad":{"select":"nested:value","type":"string"}}}}
            """));
    }

    @Test void colombianTypesIgnoreLeadingLanguageOnlyForValueProjections() throws Exception {
        String xml = """
            <metadata xmlns="http://www.lyncode.com/xoai"><element name="dc"><element name="type">
              <element name="none"><field name="language">es_CO</field>
                <field name="value">info:eu-repo/semantics/masterThesis</field></element>
              <element name="orphan"><field name="language">spa</field></element>
              <element name="local"><field name="language">spa</field>
                <field name="value">Sección Artículos</field><field name="language">spa</field>
                <field name="value">Journal Article</field><field name="language">eng</field></element>
              <element name="hasVersion"><field name="value">publishedVersion</field>
                <field name="language">es_CO</field></element>
            </element></element></metadata>
            """;
        var valueOnly = mapping("""
            {"types":{"forEach":["dc.type","dc.type.*"],"occurrenceStart":"value",
              "includeContext":["path"],"fields":{"value":{"select":[":value"],"type":"string","many":false}}}}
            """);
        var result = valueOnly.project(xml).path("types");
        assertEquals(4, result.size());
        assertEquals("info:eu-repo/semantics/masterThesis", result.at("/0/value").asText());
        assertEquals("Sección Artículos", result.at("/1/value").asText());
        assertEquals("Journal Article", result.at("/2/value").asText());
        assertEquals("dc.type.hasVersion", result.at("/3/path").asText());

        var withLanguage = mapping("""
            {"types":{"forEach":"dc.type.*","occurrenceStart":"value","fields":{
              "value":{"select":":value","type":"string","many":false},
              "language":{"select":":language","type":"string","many":false}}}}
            """);
        assertThrows(IllegalArgumentException.class, () -> withLanguage.project(xml));
    }

    @Test void leadingAuthorityFieldsCanAnnotateAValueButDoNotCreateOne() throws Exception {
        var projection = mapping("""
            {"descriptions":{"forEach":"dc.description.*","occurrenceStart":"value","fields":{
              "value":{"select":":value","type":"string","many":false},
              "authority":{"select":":authority","type":"string","many":false},
              "confidence":{"select":":confidence","type":"string","many":false}}}}
            """);
        var result = projection.project("""
            <metadata xmlns="http://www.lyncode.com/xoai"><element name="dc"><element name="description">
              <element name="resumo"><element name="pt_BR">
                <field name="authority">orphan</field><field name="confidence">600</field>
              </element></element>
              <element name="en">
                <field name="authority">a1</field><field name="confidence">500</field>
                <field name="value">Abstract</field><field name="value">Other</field>
              </element>
            </element></element></metadata>
            """);
        assertEquals(2, result.path("descriptions").size());
        assertEquals("Abstract", result.at("/descriptions/0/value").asText());
        assertEquals("a1", result.at("/descriptions/0/authority").asText());
        assertEquals("500", result.at("/descriptions/0/confidence").asText());
        assertFalse(result.path("descriptions").get(1).has("authority"));
    }

    @Test void mergedSelectorsPreserveOrderContextAndDoNotDuplicateOverlaps() throws Exception {
        var projection = mapping("""
            {"titles":{"forEach":["dc.title.*","dc.title.none","dcterms.title.*"],
              "occurrenceStart":"value","includeContext":["schema","qualifier","path"],"fields":{
              "value":{"select":":value","type":"string","many":false},
              "language":{"select":":language","type":"string","many":false}}}}
            """);
        String xml = """
            <metadata xmlns="http://www.lyncode.com/xoai">
             <element name="dcterms"><element name="title"><element name="alternative">
              <field name="value">Alternative first</field></element></element></element>
             <element name="dc"><element name="title"><element name="none">
              <field name="value">Español</field><field name="language">spa</field>
              <field name="value">English</field><field name="language">eng</field>
             </element></element></element>
            </metadata>
            """;
        var titles = projection.project(xml).path("titles");
        assertEquals(3, titles.size());
        assertEquals("dcterms", titles.get(0).path("schema").asText());
        assertEquals("alternative", titles.get(0).path("qualifier").asText());
        assertEquals("dc.title.none", titles.get(1).path("path").asText());
        assertFalse(titles.get(1).has("qualifier"));
        assertEquals("eng", titles.get(2).path("language").asText());
        assertEquals("dc", titles.get(2).path("schema").asText());
    }

    @Test void invalidContextConfigurationsAreRejected() throws Exception {
        for (String rule : java.util.List.of(
                "{\"forEach\":[],\"fields\":{}}",
                "{\"forEach\":[\"dc.title.*\",\"dc.title.*\"],\"fields\":{}}",
                "{\"forEach\":\"dc.title.*\",\"includeContext\":[\"unknown\"],\"fields\":{}}",
                "{\"forEach\":\"dc.title.*\",\"includeContext\":[\"schema\"],\"fields\":{\"schema\":{\"select\":\":value\",\"type\":\"string\"}}}")) {
            assertThrows(IllegalArgumentException.class, () -> mapping("{\"x\":" + rule + "}"));
        }
    }

    @Test void recordFilterSelectsDirectAndNestedValuesWithoutChangingTheirLiterals() throws Exception {
        var profile = (com.fasterxml.jackson.databind.node.ObjectNode) ExportJson.JSON.readTree(spec("""
            {"subjects":{"select":"dc.subject.*","type":"string"}}
            """));
        var filter = profile.putObject("recordFilter");
        filter.putArray("select").add("dc.subject").add("dc.subject.*");
        filter.putArray("startsWithAny").add("ford/");
        var mapping = new XoaiExportMapping(profile);
        String template = """
            <metadata><element name="dc"><element name="subject"><field>%s</field>
            <element name="none"><field name="value">%s</field><field>free</field></element>
            </element></element></metadata>
            """;
        for (var pair : java.util.List.of(new String[]{" ford/1 ", "free"}, new String[]{"free", " ford/2 "})) {
            var data = mapping.projectIfSelected(ExportXml.parse(template.formatted(pair[0], pair[1]))).orElseThrow();
            assertEquals(pair[1], data.at("/subjects/0").textValue());
            assertEquals("free", data.at("/subjects/1").textValue());
        }
        assertTrue(mapping.projectIfSelected(ExportXml.parse(template.formatted("FORD/1", "contains ford/2"))).isEmpty());
        assertTrue(mapping.projectIfSelected(ExportXml.parse("<metadata/>")).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> mapping.projectIfSelected(ExportXml.parse("<record/>")));
    }

    @Test void canonicalHashSortsObjectsButPreservesArrays() throws Exception {
        var a = ExportJson.JSON.readTree("{\"b\":[1,2],\"a\":{\"y\":1,\"x\":2}}");
        var b = ExportJson.JSON.readTree("{ \"a\": {\"x\":2,\"y\":1}, \"b\":[1,2] }");
        assertEquals(XoaiExportMapping.canonicalHash(a), XoaiExportMapping.canonicalHash(b));
        assertNotEquals(XoaiExportMapping.canonicalHash(a), XoaiExportMapping.canonicalHash(ExportJson.JSON.readTree("{\"b\":[2,1],\"a\":{\"y\":1,\"x\":2}}")));
    }

    private static final String DC_GROUP = """
            {"items":{"forEach":["dc.title.*","dcterms.title.*"],"occurrenceStart":"value",
              "includeContext":["path","qualifier"],"fields":{
                "value":{"select":":value","type":"string","many":false},
                "language":{"select":":language","type":"string","many":false}}}}
            """;

    @Test void dcLanguageIsInheritedForEveryValueWithoutChangingSourceOrPath() throws Exception {
        var document = ExportXml.parse("""
            <metadata xmlns="http://www.lyncode.com/xoai"><element name="dc"><element name="title">
              <element name="es_CO"><field name="value">Uno</field><field name="value">Dos</field></element>
              <element name="alternative">
                <element name="eng"><field name="value">One</field></element>
                <element name="none"><field name="value">Two</field></element>
                <element name="*"><field name="value">Three</field></element>
              </element>
            </element></element></metadata>
            """);
        var items = mapping(DC_GROUP).project(document).path("items");
        assertEquals(5, items.size());
        for (int i = 0; i < 2; i++) {
            assertEquals("es_CO", items.get(i).path("language").asText());
            assertEquals("dc.title.es_CO", items.get(i).path("path").asText());
            assertFalse(items.get(i).has("qualifier"));
        }
        assertEquals("eng", items.get(2).path("language").asText());
        for (int i = 2; i < 5; i++) assertEquals("alternative", items.get(i).path("qualifier").asText());
        assertFalse(items.get(3).has("language"));
        assertFalse(items.get(4).has("language"));
        assertEquals(5, document.getElementsByTagNameNS("*", "field").getLength());
    }

    @Test void explicitLanguageAndNonDcPathsRetainTheirOriginalMeaning() throws Exception {
        var items = mapping(DC_GROUP).project("""
            <metadata><element name="dc"><element name="title">
              <element name="spa"><field name="value">A</field><field name="language">pt</field></element>
            </element></element><element name="dcterms"><element name="title">
              <element name="alternative"><element name="eng"><field name="value">B</field></element></element>
            </element></element></metadata>
            """).path("items");
        assertEquals("spa", items.get(0).path("qualifier").asText());
        assertEquals("pt", items.get(0).path("language").asText());
        assertEquals("alternative.eng", items.get(1).path("qualifier").asText());
        assertFalse(items.get(1).has("language"));
    }

    @Test void flatDcPreservesAmbiguousQualifiersAndRecognizesKnownLanguages() throws Exception {
        var profile = mapping(DC_GROUP.replace("\"occurrenceStart\":\"value\",", ""));
        for (String name : new String[]{"id", "uri", "doi", "iso", "alternative", "xyz", "spa", "pt-BR", "en"}) {
            var document = ExportXml.parse("""
                <metadata><element name="dc"><element name="title"><element name="%s">
                  <field name="value">A</field>
                </element></element></element></metadata>
                """.formatted(name));
            var item = profile.project(document).at("/items/0");
            boolean language = java.util.Set.of("spa", "pt-BR", "en").contains(name);
            assertEquals(name, item.path(language ? "language" : "qualifier").asText());
            assertFalse(item.has(language ? "qualifier" : "language"));
            assertEquals(1, document.getElementsByTagName("field").getLength());
        }
    }
}
