# Registry schema — contratto condiviso Lab

Schema canonico dell'artifact registry generato dal builder condiviso
(`toolkit.registry`). Ogni repo (dataset-incubator, eurostat, dcl-bologna, ...)
genera il proprio `registry.json` con questo contratto e lo committa.

**Versione corrente: `schema_version: 2`.** Il reader accetta anche v1: la
compatibilità è centralizzata in `lab_connectors.registry.models.Registry.from_dict`,
che sintetizza le `location` v2 dal contratto `gcs`.

## Il modello unico (fusion ADR)

Un solo file `registry.json` con quattro sezioni — stesso stato (dataset.yml +
run records + parquet locali):

| Sezione | Risponde a | Contenuto | Consumatori |
|---|---|---|---|
| `datasets` | "cosa esiste e com'è fatto" | slug, columns (role/semantic_type), period, **partitions** (partizione → righe clean), **last_run**, mart_refs | ACB → dcl-mcp, data-explorer, resolver, dashboards |
| `marts` | "cosa esiste a livello analitico" | tabelle, **layout** (flat/year/glob), year, **primary_key** | dcl-mcp, data-explorer, `support external` |
| `checks` | "cosa non va" | anomalie riproducibili dal config (`warn`/`error`), vuoto = ok | ACB (triage/bootstrap) |
| `codelists` | quali dimensioni hanno un codelist | nomi: `id` dei `support: type: codelist` + stem dei CSV legacy (contenuto non embeddato) | CLI / agenti (dcl-mcp) |

### Semantica di `checks`

Ogni voce è un'anomalia **derivata** dal config/repo, non un log di run:

- `id`: soggetto (slug del dataset/mart) o nome del controllo se non ha soggetto;
- `rule`: codice stabile della regola (es. `missing_primary_key`);
- `status`: `warn` o `error`;
- `detail`: cosa manca, con il dato che lo dimostra;
- `action`: intervento suggerito.

Vuoto = tutto a posto; non si scrivono righe "ok". Regole v1:
`missing_mart`, `missing_clean_validation`, `missing_primary_key`,
`missing_mart_validation`, `missing_notes`, `missing_description`,
`missing_category`, `invalid_category`. I check di run (validation, staleness)
restano nel run record, non qui.

### Semantica di `codelists`

La sezione è una lista di **nomi**, non di riferimenti: non dice dove sta il
contenuto. Un nome può arrivare da due posti:

- `support:` con `type: codelist` e `id` (es. SDMX: `FREQ` → `freq`), che il
  toolkit materializza in `out/data/support/<name>/<name>.parquet` al run;
- gli stem dei CSV in `codelists/` (repo legacy), che restano nel repo finché
  non migrano a un support.

I due insiemi possono sovrapporsi con nomi diversi per lo stesso codelist
(es. eurostat: `unit`/`units`, `obs_flag`/`flags`). Per risolvere il contenuto
la fonte è il `dataset.yml` del repo, non questo campo.

Il contratto di pubblicazione vive nel blocco `gcs`:

```json
"gcs": {"prefix": "open-politica/", "clean": "year"}
```

I path **non** sono scritti voce per voce: `lab_connectors.registry.locations`
li deriva da `gcs` + `partitions` + `marts[].layout`. Verificato su tutto il
workspace: 544/544 clean e 1.197/1.197 mart identici al builder precedente.

## Regole di derivazione (lab-connectors)

| Layer | Condizione | Path |
|---|---|---|
| clean | `gcs.clean=year`, 1 partizione | `{prefix}{slug}/{year}/{slug}_{year}_clean.parquet` |
| clean | `gcs.clean=year`, >1 partizioni | `{prefix}{slug}/*/{slug}_*_clean.parquet` |
| clean | `gcs.clean=flat`, 1 partizione | `{prefix}{slug}/{slug}_{year}_clean.parquet` |
| clean | `gcs.clean=flat`, >1 partizioni | `{prefix}{slug}/{slug}_*_clean.parquet` |
| clean | nessuna partizione (mart-only) | nessuna location |
| mart | `layout=flat` | `{prefix}{dataset}/{table}.parquet` |
| mart | `layout=year` | `{prefix}{dataset}/{year}/{table}.parquet` |
| mart | `layout=glob` | `{prefix}{dataset}/*/{table}.parquet` |

Regole del builder:
- **Campi strutturali**: `slug`, `source_id`, `tags`, `category` e `period`
  derivano dal `dataset.yml` (manifest). Il registry precedente non li
  sovrascrive, nemmeno sulle entry preservate senza parquet locale.
- **Campi editoriali**: `name` e `description` possono essere preservati dal
  registry precedente. Per le entry non rieseguite restano preservati anche
  `location`, `columns` e `last_run` (servono a non perdere il pubblicato).
- `partitions`: partizioni con parquet locale; le partizioni non rieseguite
  (CI per-dataset) sono preservate dal registry committato (il locale vince).
- `last_run`: record con `started_at` massimo su **tutte** le partizioni
  (non l'anno più alto: per i dataset previsionali l'anno massimo è nel futuro).
- `last_pipeline_run`: blocco additivo con `pipeline_run_id`, `at`, `status`
  (padre autorevole, non derivato dai figli) e `years` dei child; assente se
  non esistono PipelineRun.
- `clean_rows` non sta nel file: è `sum(partitions.values())`, calcolata a valle.
- `period`: copertura dichiarata (`time_coverage`), non le partizioni.
- Campi vuoti non scritti (regola `_omit_empty`).
- `marts[].layout`: tabella con `years` esplicite → flat; repo `--flat` → flat;
  dataset multi-anno → glob; mono-anno → year.

## Compatibilità

Il reader accetta esclusivamente `registry.json` (fusion ADR). Il fallback
legacy sui vecchi file separati (`clean_catalog.json`, `mart_catalog.json`,
`pipeline_signals.json`, `codelists.json`, `entity_graph.json`) è stato
rimosso (PR #468): tutti i repo del workspace sono migrati.

Regole di transizione v1 → v2:
- un repo non ancora rigenerato resta leggibile (v1: `location` per voce,
  `signals`, `stage`); ACB ne deriva `last_run`/`clean_rows`;
- un consumer che vede `schema_version: 1` non deve assumere `partitions`.
