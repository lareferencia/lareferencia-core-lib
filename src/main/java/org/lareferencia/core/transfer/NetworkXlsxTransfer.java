package org.lareferencia.core.transfer;

import static org.lareferencia.core.transfer.NetworkTransferDtos.*;

import org.lareferencia.core.metadata.ResourceLinkSelectors;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.HashSet;

import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellType;
import org.apache.poi.ss.usermodel.DataFormatter;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.ss.usermodel.WorkbookFactory;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.lareferencia.core.domain.ApplicationAction;
import org.lareferencia.core.domain.Network;
import org.lareferencia.core.domain.Transformer;
import org.lareferencia.core.domain.Validator;
import org.lareferencia.core.repository.jpa.NetworkRepository;
import org.lareferencia.core.repository.jpa.TransformerRepository;
import org.lareferencia.core.repository.jpa.ValidatorRepository;
import org.lareferencia.core.task.ApplicationActionCatalogService;
import org.lareferencia.core.task.NetworkActionConfigurationService;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.context.annotation.Lazy;
import org.springframework.scheduling.support.CronExpression;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * One portable workbook for Admin and the offline shell. Import the class explicitly
 * only in applications that supply POI. The live Harvester supplies scheduling hooks.
 */
@Lazy
public class NetworkXlsxTransfer {
    static final String SHEET = "Fuentes";
    static final int FORMAT_VERSION = 1;
    static final List<String> COLUMNS = List.of("sourceId", "acronym", "name", "institutionName",
            "institutionAcronym", "published", "originUrl", "metadataPrefix", "metadataStoreSchema",
            "scheduleCronExpression", "attributeProfile", "attributesJson", "setsJson", "propertiesJson",
            "prevalidatorRef", "validatorRef", "transformerRef", "secondaryTransformerRef", "actionsJson", "tagsJson", "resourceLinkXpathsJson");
    private static final int MAX_ROWS = 10_000;
    public static final int MAX_FILE_BYTES = 10 * 1024 * 1024;

    private final NetworkRepository networks;
    private final ValidatorRepository validators;
    private final TransformerRepository transformers;
    private final NetworkAttributeProfiles profiles;
    private final NetworkActionConfigurationService actionConfigurations;
    private final ApplicationActionCatalogService actionCatalog;
    private final ObjectMapper json;

    public NetworkXlsxTransfer(NetworkRepository networks, ValidatorRepository validators,
            TransformerRepository transformers, NetworkAttributeProfiles profiles,
            NetworkActionConfigurationService actionConfigurations, ApplicationActionCatalogService actionCatalog,
            ObjectMapper json) {
        this.networks = networks;
        this.validators = validators;
        this.transformers = transformers;
        this.profiles = profiles;
        this.actionConfigurations = actionConfigurations;
        this.actionCatalog = actionCatalog;
        this.json = json;
    }

    protected RuntimeException invalid(String code, String message) {
        return new IllegalArgumentException(message);
    }

    @Transactional(readOnly = true)
    public byte[] exportWorkbook(String engine) {
        try (Workbook workbook = new XSSFWorkbook(); ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            Sheet sheet = workbook.createSheet(SHEET);
            Row header = sheet.createRow(0);
            for (int i = 0; i < COLUMNS.size(); i++) header.createCell(i).setCellValue(COLUMNS.get(i));
            int rowNumber = 1;
            for (Network network : networks.findAll().stream().sorted(Comparator.comparing(Network::getAcronym)).toList()) {
                Map<String, String> values = new LinkedHashMap<>();
                values.put("sourceId", value(network.getId()));
                values.put("acronym", network.getAcronym());
                values.put("name", network.getName());
                values.put("institutionName", network.getInstitutionName());
                values.put("institutionAcronym", network.getInstitutionAcronym());
                values.put("published", value(network.getPublished()));
                values.put("originUrl", network.getOriginURL());
                values.put("metadataPrefix", network.getMetadataPrefix());
                values.put("metadataStoreSchema", network.getMetadataStoreSchema());
                values.put("scheduleCronExpression", network.getScheduleCronExpression());
                values.put("resourceLinkXpathsJson", json.writeValueAsString(network.getResourceLinkXpaths()));
                values.put("attributeProfile", profileType(network));
                values.put("attributesJson", json.writeValueAsString(defaultMap(network.getAttributes())));
                values.put("tagsJson", json.writeValueAsString(network.getTags().stream().sorted().toList()));
                values.put("setsJson", json.writeValueAsString(network.getSets() == null ? List.of() : network.getSets()));
                values.put("propertiesJson", json.writeValueAsString(defaultMap(network.getProperties())));
                values.put("prevalidatorRef", validatorName(network.getPrevalidator()));
                values.put("validatorRef", validatorName(network.getValidator()));
                values.put("transformerRef", transformerName(network.getTransformer()));
                values.put("secondaryTransformerRef", transformerName(network.getSecondaryTransformer()));
                values.put("actionsJson", json.writeValueAsString(actions(network, engine)));
                Row row = sheet.createRow(rowNumber++);
                for (int i = 0; i < COLUMNS.size(); i++) row.createCell(i).setCellValue(safeExcel(values.get(COLUMNS.get(i))));
            }
            sheet.createFreezePane(0, 1);
            for (int i = 0; i < COLUMNS.size(); i++) sheet.setColumnWidth(i, Math.min(80 * 256, Math.max(12 * 256, COLUMNS.get(i).length() * 256 + 1024)));
            workbook.write(output);
            return output.toByteArray();
        } catch (IOException error) {
            throw invalid("NETWORK_EXPORT_FAILED", "Could not generate the source XLSX: " + error.getMessage());
        }
    }

    // A missing catalogue entry must become a row error, not mark a preview transaction for rollback.
    public ImportValidationResponse preview(byte[] file, ImportMode mode, String engine) {
        return validateRows(read(file), mode == null ? ImportMode.UPSERT : mode, engine);
    }

    /** Validate every row before writing, then save sources and policies in the same transaction. */
    @Transactional
    public ImportResult importWorkbook(byte[] file, ImportMode mode, String engine, String username) {
        List<SourceRow> rows = read(file);
        ImportValidationResponse validation = validateRows(rows, mode == null ? ImportMode.UPSERT : mode, engine);
        if (validation.invalidRows() > 0) {
            ImportRowResult first = validation.rows().stream().filter(row -> !row.valid()).findFirst().orElseThrow();
            throw invalid("NETWORK_IMPORT_INVALID", "The XLSX has " + validation.invalidRows()
                    + " invalid source rows. Row " + first.row() + " (" + first.acronym() + "): " + first.errors().get(0));
        }

        int created = 0;
        for (SourceRow row : rows) {
            Network network = networks.findByAcronym(row.acronym());
            boolean isNew = network == null;
            if (isNew) {
                network = new Network();
                created++;
            } else {
                beforeUpdate(network);
            }
            String previousCron = network.getScheduleCronExpression();
            apply(network, row);
            Network saved = networks.save(network);
            afterSave(saved, isNew, !Objects.equals(previousCron, saved.getScheduleCronExpression()));
            for (ActionRow action : row.actions()) {
                actionConfigurations.replace(saved, engine, action.actionKey(), action.enabled(),
                        action.scheduleEnabled(), action.configuration(), username);
            }
        }
        return new ImportResult(validation, created, rows.size() - created);
    }

    // Only the live service can check running jobs or register schedules after commit.
    protected void beforeUpdate(Network network) {}
    protected void afterSave(Network network, boolean created, boolean cronChanged) {}

    private void apply(Network network, SourceRow row) {
        Map<String, Object> attributes = new HashMap<>(row.attributes());
        if (!blank(row.profileType())) attributes.put("@class", profiles.get(row.profileType()).className());
        network.setAcronym(row.acronym());
        network.setName(row.name());
        network.setInstitutionName(row.institutionName());
        network.setInstitutionAcronym(blankToNull(row.institutionAcronym()));
        network.setOriginURL(row.originUrl());
        network.setPublished(row.published());
        network.setMetadataPrefix(blank(row.metadataPrefix()) ? "oai_dc" : row.metadataPrefix());
        network.setMetadataStoreSchema(blank(row.metadataStoreSchema()) ? "xoai" : row.metadataStoreSchema());
        network.setScheduleCronExpression(blankToNull(row.scheduleCronExpression()));
        network.setSets(new ArrayList<>(row.sets()));
        network.setProperties(new HashMap<>(row.properties()));
        network.setResourceLinkXpaths(ResourceLinkSelectors.forUpdate(network.getResourceLinkXpaths(),
                row.resourceLinkXpaths(), attributes));
        network.setAttributes(ResourceLinkSelectors.profileAttributes(attributes));
        // Older spreadsheets omit tags entirely. A present, empty cell clears them.
        if (row.tags() != null) network.setTags(new LinkedHashSet<>(row.tags()));
        network.setPrevalidator(validator(row.prevalidatorRef()));
        network.setValidator(validator(row.validatorRef()));
        network.setTransformer(transformer(row.transformerRef()));
        network.setSecondaryTransformer(transformer(row.secondaryTransformerRef()));
    }

    private ImportValidationResponse validateRows(List<SourceRow> rows, ImportMode mode, String engine) {
        List<ImportRowResult> result = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (SourceRow row : rows) {
            List<String> errors = new ArrayList<>();
            if (row.parseError() != null) errors.add(row.parseError());
            if (blank(row.acronym()) || !row.acronym().matches("^[A-Za-z0-9][A-Za-z0-9_-]{1,19}$")) {
                errors.add("acronym is invalid");
            }
            if (!blank(row.acronym()) && !seen.add(row.acronym())) errors.add("acronym appears more than once in this XLSX");
            Network existing = blank(row.acronym()) ? null : networks.findByAcronym(row.acronym());
            if (mode == ImportMode.CREATE_ONLY && existing != null) errors.add("source already exists");
            if (mode == ImportMode.UPDATE_ONLY && existing == null) errors.add("source does not exist");
            if (blank(row.name())) errors.add("name is required");
            if (blank(row.institutionName())) errors.add("institutionName is required");
            validateUrl(row.originUrl(), errors);
            if (!blank(row.scheduleCronExpression()) && !CronExpression.isValidExpression(row.scheduleCronExpression())) {
                errors.add("scheduleCronExpression is invalid");
            }
            try { ResourceLinkSelectors.forUpdate(null, row.resourceLinkXpaths(), row.attributes()); }
            catch (IllegalArgumentException exception) { errors.add(exception.getMessage()); }
            validateProfile(row, errors);
            checkReference("prevalidatorRef", () -> validator(row.prevalidatorRef()), errors);
            checkReference("validatorRef", () -> validator(row.validatorRef()), errors);
            checkReference("transformerRef", () -> transformer(row.transformerRef()), errors);
            checkReference("secondaryTransformerRef", () -> transformer(row.secondaryTransformerRef()), errors);
            for (ActionRow action : row.actions()) validateAction(action, engine, errors);
            String operation = existing == null ? "CREATE" : "UPDATE";
            result.add(new ImportRowResult(row.row(), row.acronym(), operation, List.copyOf(errors), List.of()));
        }
        long invalid = result.stream().filter(row -> !row.valid()).count();
        return new ImportValidationResponse("lareferencia-network-xlsx", FORMAT_VERSION, mode, rows.size(), (int) (rows.size() - invalid), (int) invalid, result);
    }

    private void validateAction(ActionRow action, String engine, List<String> errors) {
        if (action == null || blank(action.actionKey())) { errors.add("actionKey is required in actionsJson"); return; }
        if (action.configuration() == null || !action.configuration().isObject()) {
            errors.add("action " + action.actionKey() + ": configuration must be a JSON object");
            return;
        }
        try {
            ApplicationAction application = actionCatalog.require(engine, action.actionKey());
            NetworkActionConfigurationService.validateSchedule(application, action.scheduleEnabled());
            ObjectNode effective = application.getConfiguration() != null && application.getConfiguration().isObject()
                    ? (ObjectNode) application.getConfiguration().deepCopy() : json.createObjectNode();
            merge(effective, action.configuration());
            actionCatalog.validateConfiguration(application.getDefinition().path("schema"), effective);
        } catch (RuntimeException error) { errors.add("action " + action.actionKey() + ": " + error.getMessage()); }
    }

    private List<SourceRow> read(byte[] file) {
        if (file == null || file.length == 0) throw invalid("NETWORK_IMPORT_FILE_REQUIRED", "An XLSX file is required");
        if (file.length > MAX_FILE_BYTES) throw invalid("NETWORK_IMPORT_FILE_TOO_LARGE", "The XLSX must be at most 10 MiB");
        try (Workbook workbook = open(file)) {
            Sheet sheet = workbook.getSheet(SHEET);
            if (sheet == null) throw invalid("NETWORK_IMPORT_SHEET_INVALID", "The XLSX must contain a 'Fuentes' sheet");
            if (sheet.getLastRowNum() > MAX_ROWS) {
                throw invalid("NETWORK_IMPORT_ROWS_TOO_MANY", "The XLSX contains more than " + MAX_ROWS + " rows");
            }
            Map<String, Integer> columns = columns(sheet.getRow(0));
            DataFormatter formatter = new DataFormatter();
            List<SourceRow> rows = new ArrayList<>();
            for (int index = 1; index <= sheet.getLastRowNum(); index++) {
                Row excelRow = sheet.getRow(index);
                if (excelRow != null && !empty(excelRow, formatter)) {
                    rows.add(parse(index + 1, excelRow, columns, formatter));
                }
            }
            return rows;
        } catch (IOException error) {
            throw invalid("NETWORK_IMPORT_XLSX_INVALID", "Could not read XLSX: " + error.getMessage());
        }
    }

    private Workbook open(byte[] file) {
        try {
            return WorkbookFactory.create(new ByteArrayInputStream(file));
        } catch (IOException | RuntimeException error) {
            throw invalid("NETWORK_IMPORT_XLSX_INVALID", "Could not read XLSX: " + error.getMessage());
        }
    }

    private Map<String, Integer> columns(Row header) {
        if (header == null) throw invalid("NETWORK_IMPORT_HEADER_INVALID", "The Fuentes sheet has no header");
        Map<String, Integer> result = new HashMap<>();
        DataFormatter formatter = new DataFormatter();
        for (Cell cell : header) result.put(formatter.formatCellValue(cell).trim(), cell.getColumnIndex());
        for (String required : List.of("acronym", "name", "institutionName", "originUrl")) if (!result.containsKey(required))
            throw invalid("NETWORK_IMPORT_HEADER_INVALID", "Missing required column " + required);
        return result;
    }

    private SourceRow parse(int rowNumber, Row row, Map<String, Integer> columns, DataFormatter formatter) {
        String acronym = "";
        try {
            acronym = cell(row, columns, "acronym", formatter);
            String profile = cell(row, columns, "attributeProfile", formatter);
            Map<String, Object> attributes = jsonCell(row, columns, formatter, "attributesJson", new TypeReference<>() {}, Map.of());
            List<String> sets = jsonCell(row, columns, formatter, "setsJson", new TypeReference<>() {}, List.of());
            Map<String, Boolean> properties = jsonCell(row, columns, formatter, "propertiesJson", new TypeReference<>() {}, Map.of());
            List<ActionRow> actions = jsonCell(row, columns, formatter, "actionsJson", new TypeReference<>() {}, List.of());
            List<String> tags = columns.containsKey("tagsJson") ? readTags(cell(row, columns, "tagsJson", formatter)) : null;
            Map<String, Object> links = columns.containsKey("resourceLinkXpathsJson")
                    ? jsonCell(row, columns, formatter, "resourceLinkXpathsJson", new TypeReference<>() {}, Map.of()) : null;
            return new SourceRow(rowNumber, acronym, cell(row, columns, "name", formatter),
                    cell(row, columns, "institutionName", formatter), cell(row, columns, "institutionAcronym", formatter),
                    bool(cell(row, columns, "published", formatter)), cell(row, columns, "originUrl", formatter),
                    cell(row, columns, "metadataPrefix", formatter), cell(row, columns, "metadataStoreSchema", formatter),
                    cell(row, columns, "scheduleCronExpression", formatter), profile, attributes, sets, properties,
                    cell(row, columns, "prevalidatorRef", formatter), cell(row, columns, "validatorRef", formatter),
                    cell(row, columns, "transformerRef", formatter), cell(row, columns, "secondaryTransformerRef", formatter), actions, null, tags, links);
        } catch (Exception error) {
            return new SourceRow(rowNumber, acronym, "", "", "", false, "", "", "", "", "", Map.of(), List.of(), Map.of(), "", "", "", "", List.of(), "Invalid row: " + error.getMessage(), null, null);
        }
    }

    private List<String> readTags(String value) throws IOException {
        if (blank(value)) return List.of();
        JsonNode node = json.readTree(value);
        if (node == null || !node.isArray()) throw new IllegalArgumentException("tagsJson must be an array of strings");
        List<String> tags = new ArrayList<>();
        for (JsonNode tag : node) {
            if (!tag.isTextual()) throw new IllegalArgumentException("tagsJson must be an array of strings");
            tags.add(tag.textValue());
        }
        return NetworkTags.normalize(tags);
    }

    private String cell(Row row, Map<String, Integer> columns, String name, DataFormatter formatter) {
        Integer index = columns.get(name);
        Cell cell = index == null ? null : row.getCell(index);
        if (cell == null) return "";
        if (cell.getCellType() == CellType.FORMULA) throw new IllegalArgumentException("formulas are not allowed");
        return formatter.formatCellValue(cell).trim();
    }

    private boolean empty(Row row, DataFormatter formatter) {
        for (Cell cell : row) {
            if (!formatter.formatCellValue(cell).trim().isEmpty()) return false;
        }
        return true;
    }

    private <T> T jsonCell(Row row, Map<String, Integer> columns, DataFormatter formatter,
            String name, TypeReference<T> type, T empty) throws IOException {
        String value = cell(row, columns, name, formatter);
        if (blank(value)) return empty;
        T result = json.readValue(value, type);
        if (result == null) throw new IllegalArgumentException(name + " cannot be JSON null");
        return result;
    }

    private boolean bool(String value) {
        if (blank(value)) return false;
        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
            throw new IllegalArgumentException("published must be true or false");
        }
        return Boolean.parseBoolean(value);
    }

    private void validateUrl(String value, List<String> errors) {
        try {
            URI uri = URI.create(value);
            if (uri.getScheme() == null || uri.getHost() == null) errors.add("originUrl is invalid");
        } catch (IllegalArgumentException error) {
            errors.add("originUrl is invalid");
        }
    }

    private void validateProfile(SourceRow row, List<String> errors) {
        try {
            if (blank(row.profileType())) profiles.validateReference(row.attributes());
            else profiles.get(row.profileType());
        } catch (RuntimeException error) {
            errors.add(error.getMessage());
        }
    }

    private Validator validator(String name) {
        if (blank(name)) return null;
        List<Validator> found = validators.findAll().stream().filter(item -> name.equals(item.getName())).toList();
        if (found.size() != 1) throw new IllegalArgumentException(found.isEmpty()
                ? "validator not found: " + name : "validator reference is ambiguous: " + name);
        return found.get(0);
    }

    private Transformer transformer(String name) {
        if (blank(name)) return null;
        List<Transformer> found = transformers.findAll().stream().filter(item -> name.equals(item.getName())).toList();
        if (found.size() != 1) throw new IllegalArgumentException(found.isEmpty()
                ? "transformer not found: " + name : "transformer reference is ambiguous: " + name);
        return found.get(0);
    }

    private void checkReference(String field, Runnable lookup, List<String> errors) {
        try {
            lookup.run();
        } catch (IllegalArgumentException error) {
            errors.add(field + ": " + error.getMessage());
        }
    }

    private List<ActionRow> actions(Network network, String engine) {
        return actionConfigurations.list(network).stream()
                .filter(row -> engine.equals(row.getApplicationAction().getEngineType()))
                .sorted(Comparator.comparing(row -> row.getApplicationAction().getActionKey()))
                .map(row -> new ActionRow(row.getApplicationAction().getActionKey(), row.isEnabled(),
                        actionConfigurations.effectiveScheduleEnabled(row), row.getConfiguration()))
                .toList();
    }

    private String profileType(Network network) {
        Object clazz = defaultMap(network.getAttributes()).get("@class");
        if (!(clazz instanceof String className)) return "";
        return profiles.list().stream().filter(profile -> className.equals(profile.className()))
                .map(NetworkAttributeProfiles.AttributeProfileResponse::typeId).findFirst().orElse("");
    }

    private String validatorName(Validator value) { return value == null ? "" : value.getName(); }
    private String transformerName(Transformer value) { return value == null ? "" : value.getName(); }
    private static String safeExcel(String value) {
        if (value == null) return "";
        return value.startsWith("=") || value.startsWith("+") || value.startsWith("-") || value.startsWith("@")
                ? "'" + value : value;
    }

    private static String value(Object value) { return value == null ? "" : String.valueOf(value); }
    private static <T> Map<String, T> defaultMap(Map<String, T> value) { return value == null ? Map.of() : value; }
    private static boolean blank(String value) { return value == null || value.isBlank(); }
    private static String blankToNull(String value) { return blank(value) ? null : value; }
    private void merge(ObjectNode target, JsonNode source) {
        source.fields().forEachRemaining(entry -> {
            if (entry.getValue().isObject() && target.path(entry.getKey()).isObject()) {
                merge((ObjectNode) target.path(entry.getKey()), entry.getValue());
            } else {
                target.set(entry.getKey(), entry.getValue());
            }
        });
    }

    public record ActionRow(String actionKey, boolean enabled, boolean scheduleEnabled, JsonNode configuration) { }
    record SourceRow(int row, String acronym, String name, String institutionName, String institutionAcronym, boolean published,
            String originUrl, String metadataPrefix, String metadataStoreSchema, String scheduleCronExpression, String profileType,
            Map<String, Object> attributes, List<String> sets, Map<String, Boolean> properties, String prevalidatorRef,
            String validatorRef, String transformerRef, String secondaryTransformerRef, List<ActionRow> actions, String parseError, List<String> tags, Map<String, Object> resourceLinkXpaths) { }
}
