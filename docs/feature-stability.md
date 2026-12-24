# Feature Stability

Questa matrice serve a chiarire cosa il toolkit considera percorso canonico, cosa resta supportato ma secondario, e cosa non va trattato come parte del quickstart dei repo dataset clonati dal template.

| Area | Stato | Uso raccomandato |
|---|---|---|
| `query` | stable | query SQL su parquet (path o dataset.yml + layer) |
| `parquet_preview(sql=...)` | stable | API core per SQL arbitrario su parquet |
| `run` | stable | percorso canonico |
| `run --batch` | stable | batch esecuzione sequenziale; `--step all\|raw\|clean\|mart` (default `all`) |
| `run preflight --batch` | stable | preflight aggregato su lista di config (`--json` con `summary`/`rows`/`failures`) |
| `inspect` | stable | percorso canonico |
| path contract di `dataset.yml` | stable | percorso canonico |
| output `raw/clean/mart/_runs` | stable | percorso canonico |
| `inspect config --mode profile` | supported / advanced | diagnostica su RAW sporchi o ambigui |
| `profile config` | stable | profilo strutturato RAW/CLEAN/MART (`table_profile` v1); JSON o output leggibile, scrittura solo con `--out` |
| `run raw\|clean\|mart` | supported / advanced | debug e re-run parziali |
| `scout` | stable | esplorazione URL esterni, probe e routing automatico |
| `preview` | stable | profilo CSV/TSV remoto: encoding, colonne, granularità, anni |
| `mart` tabelle con `years` | stable | multi-year (sostituisce ex `cross_year`) |
| `inspect config --diff` | supported / advanced | confronto rapido segnali schema RAW tra anni |
| artifact policy | deprecated / ignored | accettato per backward compat ma senza effetto |
| `legacy_aliases` | removed | non ha più effetto — `raw_profile.json` è l'unico formato |
| config legacy | removed | usare la shape canonica; `--strict-config` non esiste più |
| `inspect url` | removed | sostituito da `toolkit scout` |

Lettura equivalente a livello package:

- core runtime: `toolkit.raw`, `toolkit.clean`, `toolkit.mart`, `toolkit.scout`, `toolkit.cli` (`run`, `inspect`)
- advanced tooling: run parziali, `inspect config --mode profile`, `inspect config --diff`
- profiling tabellare: `toolkit profile config` (engine in `core/layer_profile.py`, adapter in `domain/profiling.py`)
- compatibility only: config legacy e alias storici

Sorgenti builtin supportate dal runtime canonico: `local_file`, `http_file`, `http_post_file`, `ckan`, `sdmx`, `sparql`, `dbnomics` (catalogo unico in `toolkit.core.source_types` — registry, dispatch e contratto AI sono generati da lì). Il tipo `script` esiste ma è disabilitato di default (`TOOLKIT_ALLOW_SCRIPT_SOURCE=1`); i suoi `args` (`command`, `output`, `filename`, `upstream_url`) sono validati al load e ammette i campi dichiarativi `purpose`/`reason` (opzionali in v0, warning in `validate config` se manca `purpose`). Il runtime può conservare `.xlsx` e `.xls` in RAW e leggerli in CLEAN — il file originale resta l'artefatto sorgente.

Regola pratica:

- se stai creando o clonando un repo dataset nuovo, resta nel percorso canonico
- se devi fare recovery, diagnostica o bootstrap, usa i comandi advanced
- non basarti su compat legacy o helper frozen come parte del contratto stabile
