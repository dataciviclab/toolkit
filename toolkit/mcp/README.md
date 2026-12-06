# Toolkit MCP — DEPRECATO

> **Deprecato il 2026-12-05, rimozione prevista il 2026-12-19.**
> Usa la CLI `toolkit` (stesso backend `toolkit.domain.layer`): la mappa
> completa è in [README del repo](../../README.md#interfaccia-per-agenti-ai-cli).
> Per i dati pubblicati usa il server `dataciviclab` (dcl-mcp).
> Le sezioni sotto restano come riferimento storico fino alla rimozione.
>
> **Install**: lo stack MCP non è più nelle dipendenze base. Per avviare il
> server fino al sunset serve l'extra dedicato:
> `pip install "dataciviclab-toolkit[mcp]"`.

Server MCP locale, read-only, per ispezionare la pipeline e il catalogo
dataset del DataCivicLab.

## Tool esposti (4)

Ogni tool ha un parametro `action` che fa da dispatch.

### `toolkit_dataset` — ispezione dataset

| Action | Params chiave | Cosa fa |
|---|---|---|
| `find` | query, layer, limit, source, stage, status_filter | Cerca dataset per slug/testo/source |
| `overview` | slug, layer, year, source, profile | Schema colonne + row count + preview |
| `status` | config_path, year, since, until | Stato completo: paths, readiness, run_stats |

### `toolkit_query` — query dati

| Action | Params chiave | Cosa fa |
|---|---|---|
| `run` | datasets, sql, layer, mode, year, limit, dry_run | SQL su raw/clean/mart (catalog o pipeline mode) |
| `preview` | url, known_encoding, known_delim, known_decimal, known_skip | Preview remoto CSV/TSV |

### `toolkit_pipeline` — contratti, run history, registry

| Action | Params chiave | Cosa fa |
|---|---|---|
| `contract` | layer | Contratti pipeline (raw/clean/mart/all) |
| `runs` | config_path, year, since, until, status, limit | Run record con filtri |
| `registry_list` | — | Elenca artifact registry committati |
| `registry_show` | repo, artifact, slug | Mostra artifact registry |

### `toolkit_source` — fonti dati esterne

| Action | Params chiave | Cosa fa |
|---|---|---|
| `probe` | url, timeout | Probe HTTP: reachability + routing auto |
| `ckan` | endpoint, package_id, timeout | Fetch metadati dataset CKAN |
| `links` | url, timeout | Estrae link dati da pagina HTML |
| `sparql` | endpoint, query, timeout, max_rows | SPARQL SELECT su endpoint pubblico |

## Config workspace

Esempio `.mcp.json`:

```json
"toolkit": {
  "command": "/path/to/python",
  "args": ["-m", "toolkit.mcp.server"]
}
```

Sostituire il path del `command` con il Python reale del clone locale.

## Note tecniche

- I tool usano i `registry.json` committati nei repo del workspace
  (fusion ADR — path GCS esatti per repo) come fonte per i dataset pubblicati
- `toolkit_dataset(action="find")` unifica GCS + workspace locale (clean parquet + dataset.yml)
- `toolkit_query(action="run", mode=sql, datasets=[...])` usa DuckDB con CTE multipli
  e scope validation (blocca DDL, read_parquet, tabelle non consentite)
- Le implementazioni `*_ops.py` non sono cambiate — solo il layer MCP in `server.py`
