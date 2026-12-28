package org.lareferencia.core.transfer;

import static org.junit.jupiter.api.Assertions.*;
import static org.lareferencia.core.transfer.NetworkTransferDtos.ImportMode.*;
import static org.mockito.Mockito.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.lareferencia.core.domain.ApplicationAction;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.domain.NetworkActionConfiguration;
import org.lareferencia.core.repository.jpa.NetworkRepository;
import org.lareferencia.core.task.ApplicationActionCatalogService;
import org.lareferencia.core.task.NetworkActionConfigurationService;
import org.springframework.core.io.DefaultResourceLoader;

import com.fasterxml.jackson.databind.ObjectMapper;

class NetworkXlsxTransferTest {
    private final ObjectMapper json = new ObjectMapper();
    private final NetworkRepository networks = mock(NetworkRepository.class);
    private final NetworkActionConfigurationService policies = mock(NetworkActionConfigurationService.class);
    private final ApplicationActionCatalogService catalog = mock(ApplicationActionCatalogService.class);
    private final NetworkAttributeProfiles profiles = new NetworkAttributeProfiles(
            new DefaultResourceLoader(), json, "classpath:/missing-attribute-profiles");
    private final NetworkXlsxTransfer transfer = new NetworkXlsxTransfer(networks, null, null, profiles, policies, catalog, json);
    private final Network source = new Network();

    @BeforeEach
    void setup() {
        profiles.load();
        source.setAcronym("ZZ");
        source.setName("Repository");
        source.setInstitutionName("Institute");
        source.setOriginURL("https://example.org/oai");
        source.setTags(Set.of("pilot"));
        source.setPublished(true);
        source.setResourceLinkXpaths(Map.of("xoai", "//url"));
        when(networks.findAll()).thenReturn(List.of(source));
        when(networks.save(any())).thenAnswer(call -> call.getArgument(0));
    }

    private NetworkActionConfiguration policy(String engine, String key) {
        ApplicationAction app = new ApplicationAction();
        app.setActionKey(key);
        app.setEngineType(engine);
        app.setDefinition(json.createObjectNode());
        app.setConfiguration(json.createObjectNode());
        when(catalog.require(engine, key)).thenReturn(app);
        NetworkActionConfiguration policy = new NetworkActionConfiguration();
        policy.setApplicationAction(app);
        policy.setEnabled(false);
        policy.setConfiguration(json.createObjectNode().put("flag", true));
        return policy;
    }

    @ParameterizedTest
    @ValueSource(strings = {"flowable", "legacy"})
    void roundTripOnlyTransfersSelectedEngineAndKeepsDisabledActions(String engine) throws Exception {
        var legacy = policy("legacy", "HARVESTING_ACTION");
        var flowable = policy("flowable", "networkProcessing");
        when(policies.list(source)).thenReturn(List.of(legacy, flowable));
        String key = engine.equals("legacy") ? "HARVESTING_ACTION" : "networkProcessing";
        byte[] file = transfer.exportWorkbook(engine);
        try (var book = new XSSFWorkbook(new ByteArrayInputStream(file))) {
            var sheet = book.getSheet("Fuentes");
            assertEquals(21, sheet.getRow(0).getLastCellNum());
            var actions = json.readTree(sheet.getRow(1).getCell(18).getStringCellValue());
            assertEquals(1, actions.size());
            assertEquals(key, actions.get(0).get("actionKey").asText());
        }
        var result = transfer.importWorkbook(file, CREATE_ONLY, engine, "shell");
        assertEquals(1, result.created());
        verify(policies).replace(argThat(n -> n.getTags().equals(Set.of("pilot"))
                && n.getResourceLinkXpaths().equals(Map.of("xoai", "//url"))), eq(engine), eq(key),
                eq(false), eq(false), eq(json.createObjectNode().put("flag", true)), eq("shell"));
    }

    @Test
    void orphanCleanupSchedulesAreRejectedEvenBeforeHarvesterRefreshesTheCatalog() throws Exception {
        String key = "METADATA_ORPHAN_CLEANUP_ACTION";
        var old = policy("legacy", key);
        old.setScheduleEnabled(true);
        when(policies.list(source)).thenReturn(List.of(old));
        when(policies.effectiveScheduleEnabled(old)).thenCallRealMethod();
        try (var book = new XSSFWorkbook(new ByteArrayInputStream(transfer.exportWorkbook("legacy")))) {
            var actions = json.readTree(book.getSheet("Fuentes").getRow(1).getCell(18).getStringCellValue());
            assertFalse(actions.get(0).get("scheduleEnabled").booleanValue());
        }
        assertTrue(old.isScheduleEnabled());

        var file = workbook(NetworkXlsxTransfer.COLUMNS, Map.of("acronym", "AA"), Map.of("acronym", "BB",
                "actionsJson", """
                    [{"actionKey":"METADATA_ORPHAN_CLEANUP_ACTION","enabled":true,"scheduleEnabled":true,"configuration":{}}]
                    """));
        var error = assertThrows(IllegalArgumentException.class,
                () -> transfer.importWorkbook(file, UPSERT, "legacy", "shell"));
        assertTrue(error.getMessage().contains(key));
        assertTrue(error.getMessage().contains("scheduleEnabled to false"));
        verify(networks, never()).save(any());
    }

    @Test
    void oldShellWorkbookPreservesPoliciesAndTagsAndResolvesTheProfile() throws Exception {
        when(networks.findByAcronym("ZZ")).thenReturn(source);
        var columns = new ArrayList<>(NetworkXlsxTransfer.COLUMNS);
        columns.removeAll(List.of("actionsJson", "tagsJson"));
        assertEquals(19, columns.size());
        var file = workbook(columns, Map.of("acronym", "ZZ", "attributeProfile", "lareferencia-repository",
                "resourceLinkXpathsJson", json.writeValueAsString(Map.of("xoai", "//new"))));
        assertEquals(1, transfer.importWorkbook(file, UPDATE_ONLY, "legacy", "shell").updated());
        assertEquals(Set.of("pilot"), source.getTags());
        assertEquals(Map.of("xoai", "//new"), source.getResourceLinkXpaths());
        assertEquals(profiles.get("lareferencia-repository").className(), source.getAttributes().get("@class"));
        assertEquals("oai_dc", source.getMetadataPrefix());
        assertEquals("xoai", source.getMetadataStoreSchema());
        assertFalse(source.getPublished());
        verifyNoInteractions(policies);
    }

    @ParameterizedTest
    @ValueSource(strings = {"published", "tagsJson", "attributeProfile", "actionsJson", "resourceLinkXpathsJson"})
    void invalidSecondRowPreventsAllWrites(String field) throws Exception {
        var file = workbook(NetworkXlsxTransfer.COLUMNS, Map.of("acronym", "AA"),
                Map.of("acronym", "BB", field, "invalid"));
        var error = assertThrows(IllegalArgumentException.class,
                () -> transfer.importWorkbook(file, UPSERT, "legacy", "shell"));
        assertTrue(error.getMessage().contains("Row 3 (BB)"));
        verify(networks, never()).save(any());
        verifyNoInteractions(policies);
    }

    @SafeVarargs
    private final byte[] workbook(List<String> columns, Map<String, String>... rows) throws Exception {
        var defaults = Map.of("name", "Repository", "institutionName", "Institute", "originUrl", "https://example.org");
        try (var book = new XSSFWorkbook(); var out = new ByteArrayOutputStream()) {
            var sheet = book.createSheet("Fuentes");
            var header = sheet.createRow(0);
            for (int i = 0; i < columns.size(); i++) header.createCell(i).setCellValue(columns.get(i));
            for (var values : rows) {
                var row = sheet.createRow(sheet.getLastRowNum() + 1);
                for (String column : columns) {
                    row.createCell(columns.indexOf(column)).setCellValue(values.getOrDefault(column, defaults.getOrDefault(column, "")));
                }
            }
            book.write(out);
            return out.toByteArray();
        }
    }
}
