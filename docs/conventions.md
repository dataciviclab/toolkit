# Toolkit Conventions

## 1. Paths & Metadata
- **Risoluzione Path**: I path in `dataset.yml` sono relativi alla directory del file YAML.
- **RAW Metadata**: Ogni run scrive `raw/<dataset>/<year>/metadata.json` con `primary_output_file` (usato da CLEAN).
- **Audit**: ogni layer produce `metadata.json`; l'esito della validazione vive nel run record (`data/_runs/<dataset>/<year>/<run_id>.json`, sezione `validations`), con `ValidationResult`/`build_validation_summary` come contratto condiviso con `toolkit validate`.
- **Freschezza**: `metadata.json` registra `operational_config_hash` (configurazione operativa + contenuto SQL del layer; esclusi metadati descrittivi e regole di validazione) oltre a `config_hash` legacy. `inspect` marca `stale` quando l'hash operativo o un input upstream (sha256/bytes) non corrisponde; espone inoltre `freshness.config` (`verified|mismatch|legacy_unverified|not_available|not_applicable`) e `freshness.upstream` (`verified|partial|mismatch|not_verified|not_applicable`) per non confondere metadata legacy o input non verificabili con freschezza verificata. Per MART con tabelle annuali e flat multi-anno insieme, entrambi i metadata (hash e input) vengono verificati e combinati; i motivi indicano il layout (`per_year`/`flat`).

## 2. Artifacts Policy
`output.artifacts` non ha più effetto — profiling e SQL renderizzati sono sempre generati.
Il campo è accettato per backward compatibilità ma ignorato.

`output.legacy_aliases` è stato rimosso — non ha più effetto. Il profiler scrive solo `raw_profile.json`.

## 3. CLEAN Input & Reader Logic
Il layer CLEAN segue questa precedenza di configurazione:
1. **Metadata-first**: Se `metadata.json` è valido, usa `primary_output_file`.
2. **Reader Config**: `defaults -> suggested (formatted _profile) -> config_overrides`.
3. **Read Mode**: `strict`, `fallback` (default), `robust` (forza tipi non-breaking).

La forma canonica è `clean.read.source: auto|config_only`. Gli alias legacy
(`clean.read: auto`, `clean.read.csv.*`) restano compatibilità, non modello per nuove config.

## 4. Positional Fixed Schema
Usa `normalize_rows_to_columns: true` per CSV multi-anno instabili con schema posizionale:
- Richiede `clean.read.columns` (mapping fisso).
- **Senza `align_by_header`** (default): padding a destra per righe corte, fallisce su colonne in eccesso.
  Ideale per fonti IRPEF, AIFA, SIOPE con drift di colonne finali.
- **Con `align_by_header: true`**: allineamento per nome colonna invece che posizionale.
  Colonne attese ma non nell'header → stringa vuota. Colonne CSV extra → ignorate.
  Colonne in ordine diverso → riallineate. Ideale per fonti BDAP dove colonne
  intermedie appaiono/scompaiono tra anni (`header: true` obbligatorio).

## 5. Quirks fonti PA Italiane (Checklist)

| Quirks | Soluzione / Prevenzione |
| --- | --- |
| **Encoding** | Prevale `cp1252` (Windows). Esplicita `encoding: cp1252`. |
| **Header non standard** | Usa `header: false` e `skip: N` per saltare righe spurie. |
| **Schema Drift** | Usa `toolkit inspect config --diff` per rilevare cambi tra anni. |
| **Chiavi Geografiche** | Non normalizzare nel `clean.sql` senza documentare in `notes.md`. |
| **ZIP/XLSX** | Il toolkit non estrae ZIP; usa l'extractor corretto. |

## 6. Standard SQL Macros

Il toolkit carica automaticamente **10 macro DuckDB** in ogni esecuzione del layer CLEAN.
Sostituiscono i pattern boilerplate (`TRY_CAST`, `REPLACE` per numeri italiani,
`CASE` per boolean, `TRIM`) con chiamate leggibili.

### Macro disponibili

| Macro | Sostituisce | Frequenza in DI |
|---|---|---|
| `normalize_string(col)` | `TRIM(CAST(... AS VARCHAR))` + `''` → `NULL` | 100% |
| `cast_int(col)` | `TRY_CAST(... AS INTEGER)` | 100% |
| `cast_bigint(col)` | `TRY_CAST(... AS BIGINT)` | 100% |
| `cast_double(col)` | `TRY_CAST(... AS DOUBLE)` | 100% |
| `normalize_italian_number(col)` | `REPLACE(REPLACE(... , '.', ''), ',', '.')` | 40% |
| `normalize_italian_integer(col)` | Come sopra + `CAST(... AS INTEGER)` | 30% |
| `decode_flag(col, 'X')` | `CASE WHEN TRIM(col)='X' THEN TRUE ELSE FALSE END` | 30% |
| `remove_dot_thousands(col)` | `REPLACE(... , '.', '')` su interi | 20% |
| `safe_date(col)` | `TRY_CAST(... AS DATE)` con guardia anni 1800–2100 | — |
| `pad_code(col, width)` | `LPAD(TRIM(col), width, '0')` senza troncare | — |

### Regole

- **Stile raccomandato**: nei nuovi `clean.sql` usare le macro. `toolkit run` genera già SQL con macro quando `clean.sql` manca.
- **Retrocompatibile**: i `clean.sql` esistenti continuano a funzionare senza modifiche. Le macro sono additive.
- **Input `VARCHAR` obbligatorio**: `normalize_italian_*` e `remove_dot_thousands` falliscono con errore esplicito se ricevono una colonna già tipizzata (`DOUBLE`/`FLOAT`/`DECIMAL`), perché il formato italiano è già perso. Con `source: auto` + numeri italiani serve `clean.read.all_varchar: true` (o `columns` con `VARCHAR`).
- **Nessuna config**: non serve abilitarle in `dataset.yml` — sono sempre caricate.
- **Testabili**: `pytest tests/test_macros_sql.py -v` (49 test).

Dettaglio completo: [standard-macros.md](standard-macros.md).

## 7. Validation Gate
- RAW/CLEAN/MART: validazione registrata inline nel run record (`validations.<layer>`); per MART multi-anno anche in `mart/<dataset>/metadata.json` (`validation`).
- `toolkit validate` ri-valida gli output esistenti e restituisce lo stesso summary per layer (`passed`, `errors`, `warnings`, `checks`, `summary`).
- Config: `validation.fail_on_error: true` ferma la pipeline al primo blocco.

Versioni schema stabili:
- `metadata.json` include `metadata_schema_version`.
- Ogni validation report include `validation_schema_version`.
- I metadata CLEAN espongono `read_params_source`, `read_source_used`, `read_params_used`.

## 8. Support dataset (ADR-005)
- I support (dataset/codelist/file) si dichiarano in `support:` nel dataset.yml e si
  referenziano nel SQL **solo** con i placeholder `{support.NAME.*}` — mai con path
  hardcoded (il drift è segnalato come warning in dry-run da `check_support_path_drift`).
- Placeholder disponibili: `{support.NAME.mart}` (prima tabella), `{support.NAME.mart.TABLE}`,
  `{support.NAME.clean}` (dataset: glob locale; external multi-anno: lista URL come array SQL),
  `{support.NAME.path}` (codelist/file/external URI), `{support.NAME.outputs}`.
- Orchestrazione: i support sono eseguiti prima del candidate e riusati se gli output
  (clean+mart per dataset; parquet canonico per codelist; path per file) sono già presenti.
  Rigenerazione forzata: `toolkit run --refresh-support`.
- Codelist SDMX: parquet canonico in `out/data/support/{name}/{name}.parquet`, fuori dal
  catalogo clean (le codelist non sono dataset).
- Riferimento: [ADR-005](adr/005-support-ensure.md), schema in [config-schema.md](config-schema.md).

Rimandi:
- schema completo: [config-schema.md](config-schema.md)
- workflow avanzati e legacy boundary: [advanced-workflows.md](advanced-workflows.md)
- contratto notebook/output: [notebook-contract.md](notebook-contract.md)

---
**Done**: Contratti tecnici fissati, quirks operativi mappati.
