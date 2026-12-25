# DataCivicLab Toolkit

Motore di pipeline dati del DataCivicLab — da fonti pubbliche a dataset
pronti per l'analisi.

Prende dati grezzi da fonti eterogenee (HTTP, CKAN, SDMX, SPARQL, file locali),
li normalizza e li produce in parquet pronti per l'analisi, con un contratto
chiaro tra ogni layer.

## Per chi è

| Se sei... | toolkit fa per te perché... |
|---|---|
| **Autore di dataset** del Lab | scrivi `dataset.yml` + SQL, toolkit esegue e produce parquet RAW → CLEAN → MART |
| **Analista** | consumi i parquet già prodotti via `data-explorer` o notebook — qui trovi come sono stati generati |
| **Sviluppatore del motore** | contribuisci a `raw/`, `clean/`, `mart/`, `plugins/` — questo è il repo |

## Primi passi in 3 comandi

```bash
pip install -e .[dev]
toolkit run -c dataset.yml
toolkit inspect -c dataset.yml
```

Se `toolkit` non è nel PATH: `python -m toolkit.cli.app run -c dataset.yml`

## Pipeline: tre livelli

```
RAW ──→ CLEAN ──→ MART
```

| Layer | Contenuto | Destinazione |
|---|---|---|
| **RAW** | File originale dalla fonte, senza modifiche | Audit, verifica, debug |
| **CLEAN** | Dato normalizzato: nomi colonna coerenti, tipi fissi, schema stabile | Notebook, analisi, data-explorer |
| **MART** | Dato aggregato per report e dashboard | Report, insight rapidi |

Ogni run produce `metadata.json` e un run record (`_runs/<dataset>/<year>/<run_id>.json`) con l'esito della validazione per layer e i riferimenti di provenienza.

## Ecosistema

```
source-observatory → dataset-incubator → [toolkit] → GCS → data-explorer / dcl-mcp
```

Il toolkit non gestisce il deployment: scrive nella directory configurata.
La CI di `dataset-incubator` carica su GCS dopo ogni run validato.

## CLI — comandi essenziali

| Comando | Cosa fa |
|---|---|
| `toolkit run` | Esecuzione completa RAW→CLEAN→MART (default) |
| `toolkit run --batch <file>` | Esegue piú dataset in sequenza (`--step raw\|clean\|mart`, default `all`; `--years latest` per l'ultimo anno di ogni config) |
| `toolkit run preflight --batch <file>` | Preflight config/SQL aggregato su più dataset (`--json` con report unico) |
| `toolkit run --refresh-support` | Forza la rigenerazione dei support (di default i support con output già presenti vengono riusati) |
| `toolkit run raw` | Solo layer RAW |
| `toolkit run clean` | Solo layer CLEAN |
| `toolkit run mart` | Solo layer MART |
| `toolkit inspect` | Stato ultimo run (riassunto) |
| `toolkit inspect config --diff` | Schema-diff RAW tra anni |
| `toolkit profile config -c <slug> --layer <raw\|clean\|mart>` | Profilo strutturato e statistico del layer (`--table` per MART, `--depth deep` selettivo, `--json`/`--out`) |
| `toolkit scout <URL>` | Esplora fonte esterna (HTTP/CKAN/SDMX) |
| `toolkit preview <URL>` | Profila un CSV/TSV remoto (colonne, tipi, righe, anni, warning) |

`--config` è opzionale: se omesso, toolkit cerca `dataset.yml` nella directory corrente.
Se passi uno slug (es. `terna-electricity-by-source`), lo risolve nel workspace.

📖 **Reference completo**: `toolkit --help`

## Configurazione (`dataset.yml`)

```yaml
dataset:
  name: mio_dataset
  years: [2023]
raw:
  sources:
    - type: http_file
      url: https://example.com/dati.csv
clean:
  sql: sql/clean.sql
mart:
  tables:
    - name: basic
      sql: sql/mart/basic.sql
```

Il toolkit risolve i path relativi, esegue SQL su DuckDB e produce output in `root/data/`.

**Plugin sorgente supportati**: `http_file`, `http_post_file`, `local_file`, `ckan`, `sdmx`, `sparql`, `dbnomics` (+ `script`, gate ambientale `TOOLKIT_ALLOW_SCRIPT_SOURCE=1`).

📖 **Documenti di riferimento**:

| Documento | Contenuto |
|---|---|
| [config-schema.md](docs/config-schema.md) | Specifica completa YAML |
| [standard-macros.md](docs/standard-macros.md) | Macro SQL predefinite per clean.sql |
| [conventions.md](docs/conventions.md) | Path, metadata, manifest |
| [advanced-workflows.md](docs/advanced-workflows.md) | Resume, run parziali, debug |
| [notebook-contract.md](docs/notebook-contract.md) | Come leggere output nei notebook |
| [feature-stability.md](docs/feature-stability.md) | Cosa è stabile, sperimentale, deprecated |

## Interfaccia per agenti AI (CLI)

Le capacità del toolkit sono nella CLI, con output `--json` per gli agenti; i
dati pubblicati restano sul server `dataciviclab`
([dcl-mcp](https://github.com/dataciviclab/dcl-mcp), `gcs_query`).

| Comando | Uso |
|---|---|
| `toolkit inspect config -c <slug> -l <layer> -m schema\|preview\|profile --json` | Overview di un dataset |
| `toolkit inspect -c <slug> --json` | Stato dell'ultimo run |
| `toolkit inspect config -c <slug> -m sql --sql "…" --json` | Query SQL su un layer |
| `toolkit profile config -c <slug> --layer <raw\|clean\|mart> --json` | Profilo strutturato del layer (contratto `table_profile` v1, tempi separati) |
| `toolkit preview <url> --json` | Profilo di un CSV/TSV remoto |
| `toolkit contract --json` | Contratti di pipeline |
| `toolkit inspect runs -c <slug> --json` | Storico run |
| `toolkit registry list\|show --json` | Registry artifact |
| `toolkit scout <url> --json` | Probe/estrazione di una fonte esterna |

Per discovery org-wide con query naturali usa `dataciviclab find`.

Nota: il vecchio server MCP esponeva anche query SPARQL ad-hoc. Non hanno un
equivalente CLI: per una query puntuale usa `curl`/Python sull'endpoint,
oppure il plugin sorgente `sparql` nella pipeline (`dataset.yml`).

## FAQ — problemi comuni

| Problema | Soluzione |
|---|---|---|
| `toolkit: command not found` | Usa `python -m toolkit.cli.app` |
| Run interrotto | `toolkit run clean -c dataset.yml` (o `run mart` se clean è a posto) |
| Schema diverso tra anni | `toolkit inspect config -c dataset.yml --diff` |
| Dove sono i parquet? | `toolkit inspect -c dataset.yml` (mostra path nel riassunto) |

## Sviluppo

```bash
pip install -e .[dev]
pytest -m core                    # contratto pubblico
ruff check .                      # lint
```

**Test**: 85+ file, marker `core` (deve sempre passare), `advanced`, `compat`.
**CI**: `.github/workflows/ci.yml` — Python 3.12, ruff, coverage ≥70%.

## Struttura del repo

```
toolkit/
  toolkit/            # package Python
    cli/              # comandi CLI (typer, re-export)
    core/             # engine condiviso (infrastruttura: paths, config, catalogo source_types)
    domain/           # logica di dominio (orchestrazione)
    raw/ clean/ mart/ # layer pipeline
    plugins/          # plugin sorgente
    scout/            # esplorazione fonti (probe, http, routing)
    contracts/        # API pubblica stabile (path + contratti AI)
    profile/          # profiling RAW
  tests/              # pytest (85+ file)
  docs/               # documentazione tecnica
  project-example/    # esempio funzionante
```

## Licenza

MIT — [CONTRIBUTING.md](CONTRIBUTING.md) · [CHANGELOG.md](CHANGELOG.md)
