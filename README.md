# LA Referencia Core Library

Shared library for the LA Referencia platform: OAI-PMH harvesting, metadata
processing, catalog and validation persistence, statistics, workers and the
workflow/action engine (verified against `src/main/java/org/lareferencia/core/`, 2026-11-16).

## 🎯 Packages (`org.lareferencia.core`)

| Package | Purpose |
|---|---|
| `domain` | Entities and value objects |
| `metadata` | Metadata stores (FS/H2/SQLite) and snapshot handling |
| `repository.catalog` | SQLite OAI catalog (`oai_record`, incremental `change_type` `N`/`U`/`D`) |
| `repository.validation` | SQLite validation persistence (`validation.db`, rules, occurrences) |
| `service` | Metadata, validation, statistics and indexing services |
| `worker` | Harvesting, validation, indexing and cleaning workers |
| `task` | Actions, scheduling and the legacy workflow engine |
| `flowable` | Optional BPMN (Flowable) engine integration |
| `util` | Cross-cutting utilities (`ConfigPathResolver`, …) |
| `embedding` | Embedding support |
| `oabroker` | OA Broker integration |
| `export` | Read-only LGK export, XOAI mapping, batches, provenance and SQLite package index |

Conventions: the current namespace is `org.lareferencia.core` (never the legacy
`org.lareferencia.backend`). See
[`docs/REFACTORING_PACKAGE_STRUCTURE.md`](../docs/REFACTORING_PACKAGE_STRUCTURE.md).

Key behaviors:

- **Incremental validation** checks the parent manifest and validator fingerprint
  before reusing validation results. It streams deletions first, then new and
  updated records. Catalogs without `change_type` fall back to full validation.
  See [`docs/ISSUE_INCREMENTAL_RECORD_PROCESSING.md`](../docs/ISSUE_INCREMENTAL_RECORD_PROCESSING.md).
- **Validation progress** saves valid and transformed counts every 1,000 records
  and recomputes totals from all active rows at completion. Transformer rules
  can implement `BatchLookupRule` to prefetch data for one page at a time.
- **Configuration directory** resolved through `ConfigPathResolver`
  (`app.config.dir`, default `config`; see [`docs/CONFIG_DIRECTORY.md`](../docs/CONFIG_DIRECTORY.md)).
- **Workflow**: `workflow.engine=legacy` (TaskManager) or `flowable` (BPMN);
  action configuration tables consolidated in `V5.0.0.8__Harvester_action_configuration.sql`
  (see [`docs/WORKFLOW_ACTIONS.md`](../docs/WORKFLOW_ACTIONS.md)).

## Metadata export

`MetadataExportService` reads completed LGK snapshots through dedicated immutable
SQLite connections. It rejects non-empty WAL files instead of exporting stale
data, verifies source consistency and records per-record failures. Mapping
profiles, package layouts and the enrichment-return contract are described in
[the export guide](../docs/METADATA_EXPORT.md) and
[the exchange format](../docs/METADATA_EXCHANGE_FORMAT.md).

`export(request, previousDirectory)` compares the current LGK to a complete
v2 package, reading the previous `records.sqlite` or cumulative
`inventory.sqlite`. It emits only additions and updates. Read the new
inventory's `removed` table even when there are zero exported records.
The existing `export(request)` continues to produce a full export.

## 📄 License

Licensed under the **GNU Affero General Public License v3.0 (AGPL-3.0)**.  
See [LICENSE.txt](../LICENSE.txt) for complete terms.

## 📧 Support

**Email**: soporte@lareferencia.redclara.net

---

**LA Referencia** - Red Latinoamericana y de España de Ciencia Abierta  
Part of the LA Referencia Platform; Maven version inherited from `lareferencia-parent`.
