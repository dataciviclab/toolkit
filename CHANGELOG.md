## [Unreleased]

### Removed

- **Server MCP `toolkit`**: rimosso `toolkit/mcp/` (`server.py`, `*_ops.py`, `cli_adapter.py`, `response.py`, `path_safety.py`, `types.py`, `errors.py`, README), i test `test_mcp_*` e l'extra `mcp` (`lab-connectors[mcp]`) dalle dipendenze. Era deprecato dal 2026-12-05 (sunset 2026-12-19). Le capacità di ispezione e query restano nella CLI (`toolkit inspect config`, `inspect runs`, `contract`, `registry`, `scout`, `preview`); discovery org-wide e dati pubblicati passano a dcl-mcp (`find`, `gcs_query`). Rimossa anche la query SPARQL ad-hoc che il server MCP esponeva (`toolkit_source(sparql)`): non è coperta dalla CLI, usare `curl`/Python sull'endpoint o il plugin sorgente `sparql` in pipeline.

### Added

- **Profilo RAW: persistenza campi runtime, sniff e prestazioni** — `raw_profile.json` persiste `null_counts`, `year_min/max`, `rejected_rows`, `reject_reasons`, `ignore_errors_strict_readable` (l'inferenza NOT NULL in `clean/validate.py` resta opt-in con `clean.validate.infer_not_null: true`, default `false`). `inspect config -m profile` rigenera davvero il profilo (prima leggeva solo un `raw_profile.json` preesistente). Fix sniff: `cp1252` prima di `latin-1`, delim/decimale quote-aware su record logici, header multiline/BOM; i warning del profilo compaiono in `validate raw`, `inspect` e readiness senza far fallire il run. Prestazioni: il profiler materializza la view CSV in una temp table (solo fino a 256 MB, poi resta sulla view) e usa `fetchall` per il sample evitando l'import di pandas.
- **`--years latest`** in `run`/`run --batch`/`run preflight`/`validate`: selettore per-config che risolve `max(dataset.years)` in `iter_selected_years` (non combinabile con anni espliciti; è l'ultimo anno configurato, non l'ultimo disponibile sulla fonte). Fix batch: `--year N` con `--batch` ora equivale a `--years N` (prima veniva ignorato in silenzio) e `--year`+`--years` insieme danno errore d'uso. Test: `tests/test_years_selection.py`, `tests/test_batch_cli.py`.
- **`toolkit run preflight --batch FILE`**: preflight su più `dataset.yml` con report aggregato (`--json`: `summary`, `rows` con `dataset/config/years/status/duration/config_ok/sql_syntax_ok/sources_unreachable`, `failures`); continua sui fallimenti, esce 1 se almeno una config fallisce; `--batch` e `--config` alternativi. Motore batch condiviso estratto in `toolkit/cli/batch.py` (`read_config_list`, `fallback_label`, `stdout_guard`, `finish_batch_report`), riusato da `run --batch` senza cambi di contratto. Test: `tests/test_batch_cli.py`.
- **`toolkit run --batch FILE --step all|raw|clean|mart`**: il batch può eseguire un solo layer (default `all`, comandi esistenti invariati). `--step` vale solo con `--batch`; se mancano gli input del layer (RAW per clean, CLEAN per mart) fallisce con l'errore esistente, senza fallback a `all`. Il Batch Report `--json` aggiunge `step` a ogni riga. `_run_pipeline` ora calcola le validazioni richieste e il mart multi-anno in base allo step eseguito. Fix: in caso di errore prima del caricamento del config, il report usa lo slug della directory del config invece dello stem `dataset`. Test: `tests/test_batch_cli.py` (forwarding, validazione CLI, run raw→clean→mart, label fallback).
- **`pad_code(val, width)` tra le macro SQL standard**: zeri iniziali a larghezza fissa con `TRIM`, vuoto/`NULL` → `NULL`, senza troncare valori più lunghi di `width`. Rimpiazza `LPAD(normalize_string(x), N, '0')`, che ricorre in 30 `clean.sql` del workspace. Il contratto la espone da solo (auto-generato da `macros.sql`). Allineata anche la guida: `standard-macros.md` documenta `safe_date` (già in `macros.sql` dal #547 ma assente dalla doc) e il conteggio delle macro passa da 8 a 10 in `conventions.md` e `config-schema.md`.
- **Freshness delle codelist `support`**: la materializzazione scrive `out/data/support/{name}/metadata.json` (`fetched_at`, `origin`, `codelist_id`, `rows`). Con `support[].max_age_days: N` la codelist viene rifetchata quando il sidecar supera N giorni o manca; senza il campo resta il riuso skip-if-exists. Serve a NUTS/NACE, che cambiano senza un `--refresh-support` manuale.
- **Model contract checks nel registry** (`checks`): oltre a `missing_mart`, `build_checks` segnala `missing_clean_validation`, `missing_primary_key`, `missing_mart_validation`, `missing_notes`, `missing_description`, `missing_category`, `invalid_category`. Ogni voce ha `id` (soggetto) e `rule` (codice stabile), così dashboard/ACB possono aggregare per regola. I check restano derivati dal config/repo, senza rete e senza rerun; vuoto = sano. Misurazioni reali: `imprese-italia` 0 dopo la bonifica, `indice-pa` 34 su 9 dataset non bonificati, `eurostat` 104 su 52 dataset (50 senza pk, 51 senza note, 3 category fuori vocabolario).
- **Registry: guardia anti-regressione locale→pubblicato**: se `out/` locale è più vecchio del `registry.json` committato, `last_run`, `partitions` e `columns` pubblicati non vengono sovrascritti; il locale vince solo se più recente. Evita il rollback osservato su `eurostat` (locale 2026-08/09 vs registry 2026-12) e su `imprese-italia` (54.432 vs 57.456 righe).
- **Readiness dei compose mart-only**: RAW/CLEAN non sono più `fail` quando il dataset non li ha; il compose risulta `ready` invece di `incomplete`, e il warning `clean.validate.primary_key` non scatta più sui mart-only.
- **Transizione RAW→CLEAN per crescita righe/colonne**: `row_growth_pct`, `row_ratio` e `col_growth_count` affiancano `row_drop_pct`/`col_drop_count` (backward compatible). I log mostrano `raw->clean: x19.0 righe (+1800%)` per un `UNPIVOT`, non `-1800%`. Lo scaffold non segnala più come "non mappate" le colonne consumate da `UNPIVOT ... COLUMNS(...)` o citate nella SQL con un alias diverso.
- **`clean.read.keep_default_na` (Excel)**: con `false` le celle che pandas tratterebbe come null (`NA`, `N/A`, `NaN`, `NULL`) restano stringhe. Serve ai codici che coincidono con quei valori: la provincia `NA` (Napoli) spariva silenziosamente (3.136 righe su un dataset reale). Default `true` = comportamento storico.
- **`source_file` e `inject_column` anche per Excel**: il path Excel ora espone `__source_file` (nome del file raw) e applica `inject_column` per source, come già faceva il path CSV. Serve ai dataset che uniscono più workbook con lo stesso schema e devono conservare la provenienza (es. durata civile SICID/SIECIC). `params_used` registra entrambi.
- **`clean.read.sheet_name` per pattern e multi-foglio**: la selezione del foglio Excel ora accetta un glob case-insensitive (`*quantitativ*`) o una lista di fogli da concatenare. Con la lista la view `raw_input` espone `__sheet_name`, così un campo che nel foglio manca si ricostruisce in SQL (`COALESCE(tipo_ufficio, __sheet_name)`). Un glob che matcha più fogli in modalità singola è errore esplicito, non una scelta silenziosa. Sblocca i dataset che esistevano solo per selezionare fogli: giustizia penali/civili (4 fogli omogenei), durata civile (`data`/`Data` tra due file), CCNL. `clean.read` resta per dataset: con più file la stessa selezione vale per tutti. Corretta anche la doc che attribuiva a `mode: all` la lettura di più fogli (in realtà seleziona più file).
- **Support: `{support.NOME.mart.TABELLA}` è per-anno**: per un support `dataset` multi-anno il placeholder è il file dell'anno del **run**, non più sempre `years[0]`; fallback al primo anno del support se l'anno non è dichiarato, e le tabelle con `years` espliciti restano flat. Per un `external` con `table` e URI per-anno (`{year}`) la stessa mappa espone l'URL dell'anno del run; un URI glob resta non mappato (non è leggibile per-anno via HTTP). Sblocca i compose multi-anno che leggono un mart per-anno (rifiuti-urbani 2018-2024) senza `raw` locale.
- **`preflight --sql-only` (gate CI senza rete)** (#564): salta probe e preview, `sources`/`sql_validation` restano vuoti e il report contiene solo config check + `sql_syntax`. Serve allo step bloccante della CI, che deve validare la sintassi SQL ma non ha bisogno delle fonti: su `open-inps/inps-bilancio-gestionale` (4 source con ~15 s di latenza) il gate passa da ~157 s a **0,66 s**. Implica `--sql-check`: un "sql-only" che non controlla il SQL sarebbe un passe-partout silenzioso. Il binding advisory continua a richiedere la rete e va in un job separato.
- **`ckan.args.dataset_ids` (più dataset omogenei in un solo source)**: un portale che pubblica lo stesso schema in N dataset separati (OpenGA: una per sede, 31) richiedeva N source nel `dataset.yml` — 247 righe per dataset, 11 dataset. Con `dataset_ids` un solo source scarica tutte le risorse CSV/ZIP di ogni dataset e le concatena in un CSV unico, nell'ordine della lista. L'header è quello del primo dataset; gli header successivi vengono rimossi solo se **identici**, altrimenti è errore esplicito (prima avrebbero prodotto righe disallineate in silenzio). `on_error: fail` (default) interrompe al primo dataset fallito, `skip` lo salta con un warning. Non compatibile con `split_resources`, `sample_bytes`, `resource_id`, `resource_name`. Smoke reale su OpenGA: `pareri` su 2 sedi → 24.533 righe con header unico; `ricorsi-pendenti` su 2 sedi → header CRLF identico. Contestualmente corretto il contratto AI: il catalogo dichiarava `package_id`, chiave che il codice non legge (la reale è `dataset_id`).
- **`clean.read.encoding: auto`**: decoder riga-per-riga per CSV con encoding misto (`utf-8` → `cp1252` → `iso-8859-1`), normalizzato a UTF-8 prima di DuckDB. Il raw resta intatto; si evitano le righe perse da `ignore_errors`. Attivo solo su `.csv`/`.tsv`/`.txt`; il `read_raw_to_relation` materializza la view su una temp table e cancella i file normalizzati.
- **Gate `allow_rejected_rows`**: un clean con `rejected_rows > 0` ora fallisce la validazione (`CLEAN read ha scartato …`); l'opt-out esplicito è `clean.read.allow_rejected_rows: true`.
- **`preview`/`preflight`: righe scartate e salute del read**: `PreviewResult` espone `rejected_rows`, `reject_reasons` e `strict_readable`; il preflight li riporta in `sources[]` e la CLI mostra righe scartate e “strict read fallisce”. Serviva per Consip `gare-asp`: il preflight diceva `success`, ma il run scartava 20 righe per encoding/struttura. Ora il buco è visibile anche prima del run.
- **`raw.sources[].args.format` per SPARQL**: passa `format=<valore>` all'endpoint (es. `csv`, `application/sparql-results+json`). Serve ai Virtuoso che ignorano l'header `Accept` e scelgono il formato solo via query param, come `sparql-noipa.mef.gov.it`: senza `format` la stessa query torna XML (201901: 20k righe in ~4s), con `format=csv` torna CSV diretto (`previdenziali 202601`: 138.654 righe in 12s invece di 42s + parsing XML). Default assente = comportamento storico invariato; il query param è aggiunto sia al POST sia al GET, preservando un'eventuale query string esistente.
- **Provenienza del mart multi-anno**: il `metadata.json` a livello dataset (`out/data/mart/<slug>/metadata.json`) elenca ora `inputs[]` — i parquet clean letti, con `sha256` — così il sidecar flat dice da dove viene. `toolkit inspect provenance` risolve il sidecar flat in remoto (`{slug}/metadata.json`) quando quello per-anno non esiste, e un mart multi-anno risulta `partial` con `mart multi-anno: N input clean non seguiti` invece di `full` senza aver seguito niente. Verificato su `bilancio-pubblico/bdap_ni_obiettivi` (per-anno 404 → flat 200).
- **`toolkit inspect provenance`**: ricostruisce la catena fonte → raw → clean → mart dai sidecar già pubblicati accanto al parquet (`metadata.json`, `pipeline_run.json`), senza indice nel registry. Segue `inputs[].sha256` per risalire al produttore, verifica il ponte mart→clean per checksum e dichiara `full`/`partial`/`unknown` con l'elenco esplicito dei buchi. Due sorgenti: `--source remote` (GCS, default) e `--source local` (`out/`). Nei 10 repo campionati nessun artefatto corrente ha un `pipeline_run.json`; dove il file esiste è legacy e slegato (`farmacie/2026`: run 1.38.0 contro metadata 1.53.0, con `source_urls` su un CSV diverso), quindi il lettore **non** ne attribuisce la fonte all'artefatto. Nessun campo nuovo nel `registry.json`: ricopiare la provenienza sarebbero ~3.000 voci e ~1 MB sui 47 repo, e la v2 aveva già rimosso i campi di esecuzione perché nessuno li leggeva.
- **`run_id` e `origin` nel `metadata.json` di clean e mart**: il clean scriveva gli sha256 degli input ma non l'URL della fonte, e nessun layer oltre al raw scriveva il `run_id`; la catena pubblicata si fermava al checksum. `origin` è ora copiato dal `metadata.json` del raw, `run_id` arriva dal `RunContext` del run (il mart multi-anno, operazione a livello dataset, resta senza run record proprio). Gli artefatti già pubblicati restano privi dei due campi: `provenance` li mostra come `partial`, nessun backfill.
- **Compose senza RAW (`raw.enabled: false`)**: un dataset che deriva interamente da artefatti già pubblicati non deve più fingere un RAW per far partire il CLEAN. Con `raw.enabled: false` il layer RAW esce dal piano (`run all` = `clean, mart`; `run raw` fallisce con un errore esplicito), il CLEAN non richiede la directory RAW né crea `raw_input`, e un `clean.sql` che cita `raw_input`/`raw_input_source`/`raw_input_df` fallisce con un messaggio che rimanda ai `{support.NAME.*}` (stessa regola nel dry-run). È un flag esplicito, non un'inferenza da `raw.sources` vuoto: un dataset con sorgente dimenticata continua a fallire come prima. Motivo misurato: 16 compose nel workspace dichiaravano già un `clean` che integra i support, e 6 avevano un RAW scaricato ma mai letto (uno da 33 MB). Il compose resta a tre stadi (support → CLEAN → MART): il CLEAN è l'intermedio reale, il MART il prodotto. Il clean di un compose registra i support in `metadata.inputs` (`origin` per gli external, `sha256` per i file locali): la catena di provenienza mostra le fonti invece di fermarsi al clean con `inputs` vuoto.
- **Cache locale dei support `external` (`support_cache` / `materialize`)**: un compose in loop locale rileggeva gli stessi parquet GCS a ogni run. Con `materialize: true` (o `support_cache: true` a livello dataset) l'artefatto si scarica **una volta** in `out/data/support/_external/<hash(URI canonico)>/` (per GCS `gs://bucket/key`, non l'URL firmato) e si riusa finché la fonte non cambia. La decisione è quella di ADR-007, riusata da `toolkit/raw/freshness.py`: una HEAD per i validatori (`ETag`/`Last-Modified`/`Content-Length`), riuso se coincidono col sidecar, un download altrimenti. Chiave per URI canonico: due compose dello stesso repo condividono lo stesso file e due URL firmati diversi dello stesso oggetto riusano la stessa cache; oggetti con `#`/`?`/percent-encoding hanno il nome decodificato, mentre `generation` è un campo separato in chiave cache, sidecar e metadata clean (generazioni diverse non si sovrascrivono). Gli URL JSON API di GCS restano invariati. Le cache create con la vecchia chiave (URL firmato o GCS non canonico) non vengono riusate: al primo run dopo l'aggiornamento il file viene riscaricato nella nuova directory. `--refresh-support` forza (anche su `run clean`/`run mart`); `smoke`/`--sample-*` non aggiornano la cache. La provenienza usa l'**URI canonico** della fonte (per GCS `gs://bucket/key`, stabile anche con URL firmati; per le altre fonti l'URL completo) e lo `sha256` del sidecar, non il path locale: il `metadata.json` del clean resta portabile e `inspect provenance` vede gli input materializzati come verificati. Il riuso ri-hasha il file locale (corruzione a pari size rilevata) e il tmp di download è unico per run concorrenti; `materialize` su un support non-`external` è un errore. La directory non è un layer, non entra nel registry e non viene sincronizzata su GCS. Misurato su server locale: primo run 1 GET, secondo run 0 GET (solo HEAD), sorgente cambiata → 1 GET.
- **Fingerprint della fonte RAW** (`raw.sources[].freshness: probe`): il run raw non riscarica una fonte i cui validatori HTTP (`ETag`, `Last-Modified`, `Content-Length`, letti con una HEAD) coincidono con quelli del run precedente e i cui file sono ancora su disco. Indipendentemente dall'opt-in, byte identici al run precedente non vengono più riscritti: con `output_policy: versioned` il raw smetteva di accumulare `file_1`, `file_2`, … a ogni run identico. Lo stato vive nel `metadata.json` del layer (`fingerprints.<name>`, legato a un `source_hash`: tipo, args, extractor, client, policy), il risparmio è nel run record (`metrics.reused_sources` con `basis: probe|content`). Anche il profilo raw viene riusato quando il file primario e il `dataset.yml` sono invariati (`profile.reused: true`), con guardie su versione del toolkit e stato `ok`. Misurato su `farmacie` (CSV 11 MB): layer raw da 5,19 s a 0,52 s. Solo per i tipi che espongono la HEAD (`http_file`, dichiarato nel catalogo sorgenti): su un tipo senza validatori la config è rifiutata al load. ADR-007.
- **`mart.tables[].row_group_size`**: righe per row group nel parquet mart (default DuckDB 122.880). Serve alle tabelle lette **per chiave** da file remoti: il row group è l'unità minima che il reader scarica, quindi una tabella più piccola del default finisce in un blocco solo e ogni lookup legge tutto il file. Misurato su `legal-graph`/`mart_legal_texts` (22.567 righe, 80 MB): da GCS un `legal_text` leggeva 77 MB per una riga; con 12 row group ne legge 6,3 (12×). Minimo 2048 righe (STANDARD_VECTOR_SIZE): valori più bassi sono rifiutati, perché DuckDB li alzerebbe in silenzio. Vale per `mart.tables[]` per-anno e multi-anno; i livelli `mart.hierarchy` non lo espongono.
- **`toolkit preview <URL>`**: comando CLI per profilare un CSV/TSV remoto (encoding, delimitatore, colonne, tipi, righe, missingness, warning, granularità, intervallo anni). Usa `toolkit.profile.preview.preview_url`, la stessa implementazione già usata da MCP `toolkit_query(preview)` e da `run preflight`. La funzione esisteva nel codice ma non era registrata: nessun nuovo motore, solo l'entry point che mancava.
- **`clean.read.all_varchar`**: pass-through di `all_varchar=true` a DuckDB (`read_csv`). Tutte le colonne restano `VARCHAR` e lo sniffing non assegna tipi numerici. Protegge dai numeri in **formato italiano** con `source: auto`: lo sniffing tipizza `DOUBLE` una colonna i cui valori hanno un solo punto (`"121.330"`) e le macro `normalize_italian_*` la corrompono (×10 / ÷10). Una riga di config al posto di dichiarare a mano 15–22 colonne `VARCHAR`. Consente anche la lettura per nome colonna quando l'ordine cambia tra anni (#520).
- **Registry: dataset mart-only**: i compose senza `clean:` non restano più fuori dal catalogo con i mart orfani. `build_clean_catalog` emette una entry dataset con metadati e `mart_refs`, senza `columns`/`location`; `registry.schema.json` rende i due campi opzionali. Così ACB/MCP vedono il dataset (`find`/`explore`) e risolvono i suoi mart (`gcs_query`).
- **`toolkit run preflight --sql-check`**: preflight con validazione SQL in due stadi. `sql_syntax` è un parse-only (`json_serialize_sql`) di clean e mart SQL, bloccante e deterministico: non richiede RAW, schema o support materializzato (i placeholder `{...}` sono neutralizzati e i riferimenti `{support.NOME}` confrontati con i support dichiarati; i commenti fuori dai letterali sono esclusi). `sql_validation` è il binding reale contro lo schema del preview, advisory e disponibile solo per le fonti CSV che espongono colonne. Il report espone anche `col_types` per fonte. Misurato sul workspace: 634/636 config passano il syntax check con 0 falsi positivi (i 2 fail sono config davvero invalidi), 1 file `PIVOT` saltato.
- **`toolkit run --dry-run` documentato** in `docs/advanced-workflows.md`: validazione del binding senza eseguire i layer, limiti dell'euristica senza schema, nota sul run record `DRY_RUN` scritto in `data/_runs`.
- **`mart_name`** (#425): pipeline mode, CLI (`toolkit inspect config --mart-name`) e MCP (`toolkit_query`) selezionano la tabella mart per nome invece che per indice. `mart_index` resta per backward compat ma e' deprecato; un nome non dichiarato fallisce con l'elenco delle tabelle disponibili.
- **Registry: codelists dai support id** (#471): `build_codelists` deriva i nomi dalle entry `support:` con `type: codelist` e `id` (fonte canonica SDMX), con fallback ai `codelists/*.csv` per i repo legacy.

### Changed

- **MCP fuori dalle dipendenze base**: `lab-connectors[duckdb,mcp]` → `lab-connectors[duckdb]`; lo stack MCP (`mcp`, `starlette`, `uvicorn`, `sse-starlette`, `httpx`, …) resta solo negli extra `mcp` e `dev`. Il server MCP è deprecato (sunset 2026-12-19) e ogni repo dataset ne pagava l'install a ogni run CI: su `open-inps`, in venv pulita, i pacchetti installati passano da **59 a 31**. Il CLI non importa `toolkit.mcp`; i test del server lo trovano via `dev`.
- **`preview` e `preflight` condividono il contratto di lettura del dataset**: `PreviewResult` espone `read_cfg`, `read_mode` e `read_source`; `run preflight` risolve `clean.read`/`read_mode` con lo stesso `resolve_read_overrides` del CLEAN e li passa a `preview_url`. Così il preflight profila con la config reale (quote/escape/columns inclusi), non con lo sniff auto. Una fonte raggiungibile ma `profile_failed` rende ora il preflight `failed`. La CLI `toolkit preview` senza `--config` resta in modalità discovery: mostra `read_cfg` come proposta e, se serve, ritenta con quote/escape; il retry è disattivato quando la config è fornita, per non mascherare un read config incompleto.
- **`toolkit preview` espone il profilo reale**: `PreviewResult` porta ora `rows_scanned` (righe del chunk), `row_count_estimate` (proiezione a file intero quando il chunk è troncato), `sampled`, `sample_rows_count`, `missingness_top`, `warnings`, `etag`, `last_modified` e `final_url`. `preview_row_count` resta come alias deprecato del sample (max 50 righe): prima era l'unico conteggio esposto e sembrava il totale del file. La CLI stampa righe scansionate, stima, sample, tipi, missingness e warning. Il profilo sottostante (`profile_with_read_cfg`) calcolava già questi dati: erano scartati da `preview_url`. `year_min`/`year_max` ora arrivano anche dalle colonne DATE/TIMESTAMP del chunk (prima solo da nomi colonna o dai primi 50 valori interi).
- **`run preflight` espone righe, missingness e warning delle fonti CSV**: `sources[]` riporta `rows_scanned`, `missingness_top` e `warnings` oltre a colonne e tipi; la CLI mostra righe e numero di warning. Il preview li calcolava già, il preflight li scartava.
- **Registry schema v2 (catalogo derivato)**: `registry.json` diventa un catalogo di discovery, non un report di esecuzione. Il repo dichiara il contratto di pubblicazione (`gcs.prefix` + `gcs.clean`), ogni dataset porta `partitions` (partizione → righe clean, lette dai parquet) e `last_run` (ultima esecuzione reale su **tutte** le partizioni), i mart dichiarano solo `layout` (`flat|year|glob`), l'anno e la `primary_key` già presente in `dataset.yml`. I path non sono più scritti voce per voce: `lab_connectors.registry.locations` li deriva (verificato: 544/544 clean e 1.197/1.197 mart identici al builder precedente).
- **Registry: via le sezioni `signals` ed `entities`**: `signals` era una riga "ok" per ogni dataset (559 su 559 repo, 293 KB, 127 KB di campi run senza lettori) — la freschezza vive in `last_run`, le anomalie in `checks`. `entities`/`bridges` (192 KB) non avevano consumer: i join sono in dcl-mcp (`join_suggestions`, dai `semantic_type`). Rimossi `build_entity_graph`, `build_signals`, `--only-entities`; `registry show signals` resta come vista sintetizzata v1 (DeprecationWarning).
- **Registry: niente `stage`/`source`/`repo` e niente campi vuoti**: `stage` era editoriale e stale (511 dataset con parquet GCS marcati `incubating`), ora `published` è derivato dalle pagine Explorer in ACB; `source` era vuoto nel 91% dei dataset (resta `source_id`); `repo` era derivabile da `source_repo`. I campi vuoti non vengono scritti: 7.215 colonne con `"description": ""` costavano 209 KB sui 45 repo.
- **`last_run` = ultima esecuzione, non anno massimo**: `run_state.latest_run_record_abs` prendeva il run dell'anno più alto (`max(years_seen)`), che per i dataset previsionali è nel futuro (`bdap_dlb_entrate_articolo` mostrava 2027 mentre l'ultima esecuzione era 2023; 30 dataset su 694 divergevano). Ora è il record con `started_at` massimo su tutte le partizioni.
- **Righe clean dai parquet, non dai run record**: `output_rows.clean` manca nel 22% dei dataset-anno (skip incrementale). `clean_partition_rows` conta i parquet con una sola connessione DuckDB (~5 ms/file); `sum(partitions)` sostituisce il vecchio `clean_rows` che pubblicava le righe di una sola partizione (`irpef_comunale`: 7.897 → 79.257).
- **Mart: `primary_key` dal config**: `mart.validate.table_rules.primary_key` era già parsato in `DatasetManifest.mart_rules` e mai pubblicato; ora è nel registry (1.093 dichiarazioni nei dataset.yml). `required_columns`/`min_rows` restano regole di validazione, non discovery metadata.
- **`clean_parquet_flat` con anno nel filename**: il pattern in `lab-connectors/paths.json` era `{slug}/{slug}_clean.parquet` (senza anno) mentre il runner scrive `{dataset}_{year}_clean.parquet`; `PathContract.clean_location` usava il pattern sbagliato. Nessun repo usa layout flat oggi: il fix evita il bug latente.
- **`registry build` scrive il contratto**: `--prefix`/`--flat` restano flag ma il loro valore finisce in `gcs`, quindi il file è autodescrittivo e i consumer non devono più ritrovare il prefix splittando i path.
- **`clean/input_selection.py` → `core/input_selection.py`**: la selezione dei file RAW è ora un contratto condiviso, non un dettaglio del CLEAN. Il profilo RAW deve leggere la stessa relazione del clean, quindi la regola (manifest primary per `latest`, `include`/`glob` per `all`/`explicit`/`largest`) vive in `core/`. Unico importer aggiornato: `clean/run.py`.
- **Un solo lettore Excel anche per il profilo**: `profile_excel` non è più un secondo parser (pandas + missingness duplicati) ma un wrapper su `profile_with_read_cfg`, che profila la view del runtime clean. Stessa deriva già pagata sui CSV, evitata prima che si manifesti: un foglio mancante ora è `profile_failed` (visibile), non `excel_profile_failed` (silenzioso).
- **`build_suggested_read_cfg` non emette più le chiavi "robuste"**: `ignore_errors`/`null_padding`/`auto_detect`/`strict_mode` non erano mai applicate — `clean.read` le filtra (`filter_suggested_format_keys`) per non mascherare righe scartate. Il blocco era codice morto che suggeriva un comportamento inesistente; il segnale resta su `robust_read_suggested`.
- **`profile_raw` restituisce `row_count` dal profilo**: il conteggio righe non richiede più una seconda connessione che rilegge il file da capo (era un doppio full scan per ogni profilo). `profile_with_read_cfg` espone `row_count`; `profile_excel` non lo lascia più a `None`.
- **`normalize_rows_to_columns`: celle mancanti → NULL** (era stringa vuota). Il padding delle righe corte e delle colonne assenti in `align_by_header` ora usa `None` invece di `''`: una cella assente è NULL e un filtro `IS NOT NULL` la esclude correttamente. Prima serviva `normalize_string(x) IS NOT NULL` come workaround (#520).
- **`normalize_italian_*` e `remove_dot_thousands`: guardia sull'input non-VARCHAR** (#520). Le macro falliscono con errore esplicito se ricevono una colonna già tipizzata `DOUBLE`/`FLOAT`/`DECIMAL` (con decimali): a quel punto il formato italiano è già perso e la macro corromperebbe il valore in silenzio. `INTEGER`/`BIGINT`/`DECIMAL(x,0)` restano accettati (nessuna perdita di informazione).
- **Warning su `all_varchar` + `columns` insieme**: DuckDB usa solo `columns` (i tipi dichiarati) e ignora `all_varchar`. Il toolkit ora avvisa invece di lasciare l'opzione senza effetto.
- **Layering ripristinato** (PR #504): rimosse 6 inversioni di dipendenza `core → clean/domain/scout/scaffold`. `sql_validation` spostato in `domain/`, orchestration support in `domain/support.py`, `ProbePool` in `scout/pool.py`, scaffold clean.sql spostato da `raw/run.py` a `cmd_run` (comportamento invariato). Contratto condiviso `dataset_yml_slug`/`iter_workspace_dataset_ymls` in `registry/layout.py`.
- **Catalogo unico tipi fonte** (PR #505): nuovo `toolkit/core/source_types.py` come single source of truth per registry plugin, dispatch fetch e contratto AI (`contracts._SOURCE_TYPES` generato). Eliminato `_fetch_fallback` (tipo sconosciuto → `ValueError` esplicito). Tipo `script` documentato nel contratto con nota di sicurezza.
- **Run MART** (#426): i parquet non piu' dichiarati in `dataset.yml` vengono rimossi dal run (per-anno e multi-year), cosi' una tabella rinominata non lascia il vecchio file a inquinare il layer tool.

- **Validazione CLEAN/MART: colonna assente nelle regole ora errore bloccante** (P0.1/P0.2): `not_null`, `primary_key`, `ranges`, `max_null_pct` mettono la colonna mancante in `errors` invece di `warnings`; un rename non disattiva più il gate in silenzio. `max_null_pct` controlla la presenza della colonna anche su tabella vuota (`row_count=0`, es. MART senza `min_rows`). Test: `tests/test_validate_rules.py` (14 casi nuovi su confini e colonna mancante).

### Fixed

- **`WORKSPACE_ROOT` indipendente dal layout del package (F5)**: la discovery della root non dipende più solo da `Path(__file__).parents[2]`. Ordine: `DATACIVICLAB_WORKSPACE`, marker `infra/dataciviclab/workspace/workspace.toml` negli antenati della CWD e del package, fallback storico `_TOOLKIT_ROOT.parent`. `resolve_workspace_root()` risolve al momento dell'uso ed è usato da registry list/show, discovery config, catalog resolver, support e `column-values`; `WORKSPACE_ROOT` resta come alias calcolato all'import per backward compat. Test: `tests/test_workspace_root.py` (env, marker da CWD con package fuori workspace, fallback, CLI registry da marker/env).
- **Profilo RAW: rimossi audit numerici/date automatici** — `numeric_audit`, `date_audit`, i warning `mixed_numeric_format`/`date_year_out_of_range` e il plumbing `coverage_bounds` (incluso `time_coverage` dal `PipelineConfig` runtime) non erano azionati dalla pipeline: comparivano in `validate raw`, `inspect` e readiness, ma nessun consumer li usava per decidere, e aggiungevano ~300 righe e scansioni complete sul RAW. La validazione di formati/date resta al CLEAN con regole esplicite; restano sniff/hint per il CLEAN, parità di lettura, header multiline/BOM e persistenza dei campi runtime. Cambio firma: `profile_raw`, `profile_with_read_cfg` e `profile_excel` non accettano più `coverage_bounds`.
- **Validazione CLEAN: inferenza NOT NULL da profilo RAW ora opt-in** (`clean.validate.infer_not_null`, default `false`, con `infer_not_null_exclude`): #609 aveva persistito `null_counts` in `raw_profile.json` riattivando un'inferenza implicita già presente in `clean/validate.py`. Un RAW completo non garantisce un CLEAN non-null: i clean che azzerano sentinelle o applicano `TRY_CAST`/`safe_date`/`CASE` producevano NULL su colonne inferite e fallivano. Con il default `false` il comportamento torna quello precedente; l'inferenza si abilita esplicitamente per dataset.
- **Registry: colonne dei mart-only perse nelle run selettive**: con un batch selettivo il compose mart-only non viene rieseguito, quindi in `out/` non c'è il suo mart; il builder ricostruiva l'entry dal manifest e scartava `columns` (il fallback all'entry committata era disattivato da `not is_mart_only`). Visto su `open-ccnl`: `ccnl_analisi` perdeva le 55 colonne di `mart_ccnl_intelligence` dal registry committato (283 righe cancellate). Ora, se il mart locale manca, le colonne si preservano dall'entry esistente; i dataset normali seguono il percorso invariato. Test: `test_clean_catalog_mart_only_keeps_columns_without_local_mart`.
- **`preflight` e probe ignorano `raw.sources[].year`** (#589): il filtro per anno si applicava solo al loop degli anni, non alle fonti: `preflight --years 2025` sondava anche le source dichiarate per il 2019 e le etichettava 2025. Su `open-aci/aci-autotrend-mensile` (7 source, 2019–2025) un run 2025 faceva 7 probe invece di 1. Ora la regola vive in `domain/source_utils.source_applies_to_year` ed è usata da `raw/run.py`, preflight e probe (`--batch --step probe`): una sola implementazione, niente copie che possono divergere. `RawSourceConfig.from_dict` valida `year` (intero o stringa numerica) e lo normalizza, quindi un valore invalido fallisce al load invece di arrivare al run. Test: `test_preflight_only_probes_sources_of_selected_year`, `test_probe_skips_source_for_other_year`, `test_source_year_rejects_non_integer`.
- **`preflight`: applica `url_suffix_by_year`** (#548): il preflight risolveva l'URL con il solo `.replace("{year}")` e ignorava il suffisso annuale che il run reale applica in `raw/_fetch_utils.py`. Per ogni fonte PA con la data nel nome file il probe sondava un URL inesistente e riportava `unsupported_format`/irraggiungibile anche quando il download funzionava (32 `dataset.yml` nel workspace usano il campo). Ora `domain/source_utils.resolve_source` riusa `_format_args`, quindi preflight e probe vedono lo stesso URL del run. Test: `tests/test_preflight_ops.py::test_preflight_applies_url_suffix_by_year`.
- **`client.headers` arriva ai plugin HTTP** (#540): la chiave era documentata e parsata in `RawSourceConfig`, ma i plugin non la ricevevano e 5 su 7 andavano in `TypeError` (`http_file`, `http_post_file`, `ckan`, `sdmx`, `dbnomics`); `sparql` la ignorava. Adozione zero perché crashava. Ora tutti i plugin HTTP uniscono gli header di config a quelli della richiesta (`Accept`/`Range` del plugin vincono), anche nei fallback wget/curl di `http_file`; `local_file`/`script` rifiutano la chiave con un errore esplicito invece di ignorarla; `client.headers` è validato come mapping `str → str`. La diagnostica propaga gli header anche a HEAD probe, Range GET del preview e fingerprint (`freshness: probe`): una fonte che li richiede non dà più 403 solo in preflight. Test: `tests/test_client_headers.py` (richiesta reale, non solo dict).
- **`encoding: auto` su estensioni non CSV**: se il read contiene `.csv` insieme a `.xls`/`.parquet`, `read_raw_to_relation` fallisce subito con `clean.read.encoding: auto supporta solo file .csv/.tsv/.txt`, invece di lasciare che DuckDB risponda `The CSV Reader does not support the encoding: "auto"`.
- **`rejected_rows` ora sono reali**: il probe di `ignore_errors` usava `SELECT count(*)`, che non popola `reject_errors`, e il probe strict falliva prima lasciando la connessione aborted. Ora il reject probe fa `COPY (SELECT * FROM read_csv(...)) TO devnull` (legge tutte le colonne, non materializza) e il probe strict gira dopo. Verificato su Consip `gare-asp`: 20 righe `INVALID ENCODING` su 22.143, non più `None`.
- **`preview`: il chunk viene tagliato all'ultimo record completo**: il Range GET da 1 MB può fermarsi a metà di un campo quotato (Consip `gareasp`). DuckDB, anche col preset robusto, non sempre recupera un record con quote non chiusa; `preview_url` ora taglia il testo all'ultimo newline fuori dalle quote prima di profilarlo. `gareasp` passa da `profile_failed` a 25 colonne e 1.844 righe (2026) con la config quote/escape.
- **Log su stderr, `--json` parsabile**: `RichHandler` ora scrive su `Console(stderr=True)`. Prima i warning finivano su stdout e un comando `--json` con warning produceva output non-JSON (visto su `toolkit preview` di Consip/MEF): andava estratto l'ultimo oggetto a mano.
- **Profilo: il retry robusto ora copre gli errori lazy**: DuckDB crea la view in modo lazy, quindi un CSV malformato non falliva al `CREATE VIEW` ma al primo `SELECT`, dentro `_sample_profile_rows`, e il profilo restituiva zero colonne senza provare il preset robusto. `read_raw_to_relation` accetta `eager=True` (usato dal profilo) e forza un `COUNT(*)` dentro il try del fallback. Test: CSV con quote non chiusa → profilo con colonne e `profile_read_retry`.
- **`preview`: retry con quote/escape su header che inizia con `#`**: alcuni CSV PA (Consip `amministrazioni2026`) hanno un header `#Identificativo...` che il reader di default non riesce a interpretare. Se il profilo fallisce e il chunk contiene quote, `preview` ritenta con `quote='"'`/`escape='"'` e aggiunge `profile_retry_quote` per dire cosa mettere in `clean.read`. Consip ora profila 7.247 righe e 11 colonne.
- **`preview` e profilo: identificatori quotati, status di profilo fallito, Content-Range autorevole**. Tre casi visti su dataset reali: (1) un header con quote letterali (`"USERNAME"`) faceva fallire la query di missingness con `zero-length delimited identifier`; ora ogni identificatore passa da `q_ident` (escape delle quote), come nel resto del toolkit. (2) `profile_with_read_cfg` non solleva: ritorna colonne vuote + `profile_failed`, e `preview` lo spacciava per `success` con 0 colonne; ora lo status è `profile_failed`. (3) su risposte 206 la dimensione da `Content-Range` batte una `Content-Length` HEAD sbagliata (MEF dichiarava 20 byte per un CSV da 1 MB), e un 200 "full" con HEAD più piccola del chunk viene marcato `sampled`. Verificato su `opencivitas` (19.967 righe, 5 colonne) e `mef_partecipazioni_2023` (1.587 righe, 93 colonne).
- **`run --batch --refresh-support`: il flag ora arriva al singolo dataset**. `_run_batch` non accettava `refresh_support` e non lo passava a `_run_pipeline`, quindi il flag dichiarato dal CLI veniva ignorato in batch: i support con output già presenti restavano vecchi e l'unico modo per forzarli era `run --config`. Ora il flag è propagato (default `False`, comportamento invariato). Test: `tests/test_batch_cli.py::test_batch_forwards_refresh_support`.
- **SPARQL: un CSV troncato non passa più come risposta valida**. Un endpoint che chiude la connessione a metà risposta può restituire HTTP 200 con un corpo CSV interrotto: il parser non se ne accorge e il CLEAN fallisce dopo con un errore di quoting. Il plugin ora rifiuta un CSV senza newline finale (`DownloadError`, quindi retry), così la pagina viene ritentata invece di salvare un raw corrotto. Caso reale: `sparql-noipa` 2023, 1,9 MB troncati a metà riga su una risposta che doveva essere ~18 MB.
- **Registry: i campi strutturali seguono il manifest, non il registry precedente**. `source_id`, `tags`, `category` e `period` non sono più nel merge editoriale: un vecchio `registry.json` non può conservare un'identità fonte o una categoria stale (caso reale: `pensioni_pa_dag` `inps` nel registry, `mef_dag` nel `dataset.yml`). Il percorso delle entry preservate senza parquet locale (`_slim_dataset_entry`) riconcilia gli stessi campi dal manifest; restano editoriali `name`/`description` e preservati `location`/`columns`/`last_run`.
- **dbnomics: `origin` è l'URL, non l'id del dataset**. `_fetch_dbnomics` restituiva `(payload, dataset)` (es. `ISTAT/93_498`), quindi il clean scartava l'origine — il filtro pubblica solo locator `http(s)` — e la catena si fermava al checksum anche per una fonte HTTP perfettamente citabile. Il plugin ora espone `resolve_url()` (fonte unica del formato `{base}/series/{provider}/{dataset}`, già usato da `_get_json`) e l'adapter la usa come origine. Verificato con test sull'adapter: l'`origin` prodotto attraversa il filtro e arriva nel `metadata.json` del clean.
- **Commenti SQL nei template: riconosciuti anche inline e fuori dai letterali**. `core/template.py::_strip_sql_comments` usava `^\s*--.*$`: escludeva solo le righe che iniziano con `--`. Due conseguenze: un commento inline con un placeholder sconosciuto faceva fallire `render_template` (`unresolved placeholders`) e un esempio `{support.…}` in un commento inline veniva letto come riferimento reale dal check di sintassi. Ora la funzione distingue commenti (`--` fino a fine riga, `/* … */`) da letterali e identificatori quotati, e **non tocca il contenuto dei letterali**: i 713 template `{support.*}` dentro `read_parquet('…')`/`read_csv('…')` restano visibili. I newline dei commenti di blocco sono conservati. Limite noto: il dollar-quoting (`$$…$$`) non è gestito (0 usi negli SQL dei dataset).
- **Dry-run SQL: validazione contro lo schema reale e quattro bug di binding**. (1) Il fallback riconosceva una sola variante del messaggio DuckDB per colonna assente: ora copre `Referenced column "x" not found`, `... and can't find in alias map` (anche qualificato `r."x"`), `Column "x" referenced that exists in the SELECT clause` e `Values list "r" does not have a column named "x"`. (2) Il placeholder forzava `VARCHAR`: ora prova in cascata i tipi dichiarati in `clean.read.columns`, poi `VARCHAR`, `INTEGER` e `TIMESTAMP`; con `raw_schema` (preview/profilo) non inventa nulla. (3) `_validate_mart_sql` non passava `root` a `resolve_support_payloads`: ogni compose con support `file`/`codelist` falliva con "requires the candidate root". (4) Un SQL che finiva con un commento `--` commentava la parentesi del wrapper (`syntax error at end of input`) e un preview `support` non materializzato faceva bocciare i mart invece di saltarli. Inoltre i mart sono validati creando la tabella vuota in ordine (come `mart/run.py`), e con `clean.read.columns` il placeholder usa i nomi di output del runtime, non le chiavi. Misurato su 636 dataset del workspace: da 259 a **547** dry-run validi, 0 regressioni.
- **Support `type: dataset` verso un compose mart-only**: `_resolve_dataset_entry` metteva sempre il clean tra gli output attesi (ADR-005), ma un compose senza `clean.sql` non lo materializza — la risoluzione falliva con `FileNotFoundError` sul clean, cioè su un file che per costruzione non esiste. Ora il clean è atteso solo se il support dichiara `clean.sql` (la proprietà `is_mart_only` esiste già in `core/config.py` e la usano registry e `cmd_validate`); per i mart-only la chiave `clean` sparisce dal contesto template invece di valere `None`, quindi un eventuale `{support.x.clean}` fallisce nel render con un messaggio che nomina il placeholder. Impatto misurato: **112 support `type: dataset` nel workspace, 0 verso un sibling mart-only**; il primo caso che ne ha bisogno è `legal-graph`/`legal-index` (compose fratello che legge `search_keys`).
- **Profilo RAW: legge lo stesso *insieme di file* del CLEAN**. `profile_raw` usava sempre il `primary_output_file` del manifest; con `clean.read.mode: all|explicit|largest` il clean legge N file (o il sottoinsieme di `include`), quindi il profilo descriveva un'altra relazione: hint, `row_count`, `col_count` e `null_counts` sbagliati. Ora la selezione è quella del clean (`core.input_selection.select_raw_input`): i file scritti dal run corrente quando il profilo gira dentro `run_raw`, altrimenti le entry del manifest (mai la lista della directory, che include copie sciolte). Misurato: 54 dataset su 80 con selezione multi-file cambiano, con scarti fino a 8× sulle righe (`ga_sentenze` 65.768 → 501.531, `openga_ricorsi_appalto` 8.446 → 35.116 su 31 file — la directory ne conteneva 32, con una concatenazione) e colonne in più dalla union per nome (`senato_ddl` 16 → 27). I 434 dataset `mode: latest` restano sul primary: percorso invariato.
- **Profilo RAW: `.ods` non è più un "zip non supportato"**. `is_binary_file` restituiva `zip` per gli OpenDocument (ZIP + estensione `.ods`), quindi il profilo si fermava mentre il clean leggeva il file. Ora `.ods` è riconosciuto e profilato con la stessa pipeline Excel.
- **Profilo RAW: legge con la stessa pipeline del CLEAN** (`profile_with_read_cfg`). Il profiler costruiva un proprio `read_csv` a mano, mentre il clean usa `core.duckdb_read.read_raw_to_relation`. Le due copie sono divergite e il profilo falliva — in silenzio, con zero colonne — su ogni dataset che usava il formato compatto `columns: {column00: "nome:VARCHAR"}` (DuckDB riceveva `nome:VARCHAR` come tipo), `normalize_rows_to_columns` con colonne per nome, o `align_by_header`. Misurato sul workspace: **188 profili vuoti su 219** ancora riproducibili con il codice precedente; ora 0. Il profilo riusa anche `read_mode` del dataset (`strict`/`fallback`/`robust`), quindi non può più dichiarare leggibile un file che il clean rifiuterebbe.
- **Profilo RAW: un fallimento non è più silenzioso**. `metadata.json` espone `profile.status` (`ok`/`failed`) con colonne, row_count e warning; `run_raw_validation` emette `raw_profile_empty`; readiness, `inspect schema` e `review-readiness` riportano lo stato. Prima un profilo vuoto lasciava il run verde: il clean leggeva con i soli hint dello sniff leggero e si spegnevano scaffold check, inferenza NOT NULL e suggerimento `dateformat`.
- **`robust_preset` con config tipizzata**: `dict.setdefault` non sovrascriveva le chiavi presenti con valore `None`, e la config tipizzata le emette tutte: il preset robusto restava disattivato (`ignore_errors=None`, `null_padding=None`) e la lettura falliva come quella strict. Il clean non lo vedeva (riceve un dict già filtrato da `merge_read_cfg`), il profilo sì — su ogni CSV irregolare. Ora `None` vale "non impostato". Trovato dal test su `inspect profile`.
- **`inspect profile` usa il `read_mode` del dataset**: `run_profile` chiamava `profile_raw` senza `read_mode`, quindi profilava in `fallback` anche su dataset `strict`/`robust`. La garanzia "il profilo non dichiara leggibile un file che il clean rifiuterebbe" valeva solo per `run_raw`.
- **`read_parquet` multi-file: unione per nome**: il ramo che legge più file parquet nella stessa view raw non passava `union_by_name`, quindi due export della stessa fonte con colonne diverse (es. serie storica + anno corrente) morivano con `schema mismatch in glob` e il dataset non partiva. Ora usa `union_by_name=true`, come già il ramo CSV. Per file con lo stesso schema il risultato è identico. Caso reale: `dcl-bologna`/`centraline_aria`, che unisce `centraline-qualita-aria` (`reftime/stazione/value/agente_atm`) e `dati-centraline-bologna-storico` (`cod_staz/agente/data_inizio/valore/um`) per avere la serie oraria 2016-2026. Resta non coperto il caso `inject_column` + schemi eterogenei: quel ramo costruisce un `UNION ALL` posizionale di `SELECT *` per file.
- **Preflight `http_file`: client della fonte e HEAD fallito**: `run_preflight` ora passa `client.user_agent/timeout/retries` a `preview_url`; un HEAD 404/403 con Range GET riuscito non marca più la fonte come irraggiungibile. Sblocca fonti che richiedono UA browser o che rifiutano HEAD (es. PNRR Italia Domani).
- **`http_file`: fallback `wget` su 403/407**: quando requests (anche via proxy) resta bloccato, il download riprova con wget diretto e UA configurato. Sblocca AEM/Akamai (es. open-pnrr) che accettano wget ma bloccano requests.

### Removed

- **`--strict-config` e `config.strict` (codice morto)** (#539): il flag era stato rimosso dalla CLI in #304, ma il percorso restava nel package — `load_config(strict_config=...)`, `_check_unknown_keys` (con allow-list peraltro priva di `duckdb` e `registry`) e 4 documenti che lo prescrivevano. Nessun comando passava `True`, quindi il check non girava mai. Rimossi il parametro e la funzione, aggiornati i call site e la documentazione (`config-schema.md`, `advanced-workflows.md`, `feature-stability.md`, `smoke/README.md`). Il blocco `config:` residuo viene ignorato senza effetto.
- **Quality check CSV PA (`toolkit/quality/pa_csv_quality.py`)**: rimosso il modulo (834 righe, 37 test) e i 9 campi `quality_*` da `PreviewResult` e dal preflight JSON. Lo score 0-100 misurava soprattutto la forma del CSV (21 check strutturali su 37; un fail valeva -4 punti) e su un file con sole intestazioni restava "buona". I dati utili che copriva (missingness, righe, warning) sono ora esposti dal profilo preview; i check semantici/ontologie erano euristiche sui nomi delle colonne. Rimossi anche `tests/test_quality_pa_csv.py` e i riferimenti in CLI, MCP e docs.
- **Azione MCP `graph`** (`toolkit_pipeline`): rimosso il grafo cross-dataset dal server MCP. Restituiva 163 KB per 8 relazioni distinte, con filtri incoerenti (`by_domain` cambiava la forma della risposta; `by_registry`/`by_key` non filtravano i bridge) e bridge privi della colonna di arrivo. `entities`/`bridges` restano prodotti da `registry build`; la scoperta dei join è coperta da `join_suggestions` in dcl-mcp, derivata dai `semantic_type`.
- **`run_init`**: rimosso il codice morto di `toolkit run init` (mai registrato in `run_sub`). Il contratto AI non elenca più `run init`; `run` resta il comando che genera `clean.sql` quando manca.
- **Scaffold candidate da URL** (`toolkit scout --scaffold` / `--run` / `--slug`): rimosso. Il generatore produceva un `dataset.yml` senza i campi obbligatori (`source_id`, `tags`, `category`) e senza `validate`, quindi non passava il gate strict e andava comunque completato a mano; i candidate nascono da `infra/dataset-incubator/templates/candidate`. Eliminati `toolkit/scaffold/full.py`, `toolkit/scaffold/sources.py` e `profile_from_datastore`. `toolkit/scaffold/clean.py` resta: è usato da `run` per generare `clean.sql` quando manca.
- **`inspect runs --resume`**: rimosso il resume dei run (flag `--resume`/`--from-layer`, modulo `cmd_resume`, campo `resumed_from` nei run record). Zero utilizzi misurati; per un run interrotto si riparte dal layer successivo con `toolkit run clean` / `toolkit run mart`. Aggiornati README, `docs/advanced-workflows.md` e `docs/feature-stability.md`.
- **Azioni MCP a uso zero** (`toolkit_dataset`): rimosse `preflight`, `schema-diff` e `related` (0/1/2 chiamate). Restano disponibili via CLI (`toolkit run preflight`, `toolkit inspect config --diff`).
- **Facade `toolkit.mcp.toolkit_client`**: eliminata (il server importa direttamente da `schema_ops`/`scout_ops`); rimosso `reset_resolver`, mai chiamato.
- **Codice morto** (PR #505): comandi CLI mai registrati (`_run_probe_cmd`, `run_all_cmd`, `inspect paths`, comando Typer `inspect profile` — `run_profile` logica conservata), `_ALLOWED_BATCH_STEPS`, `mcp_probe_url` (mai registrato come tool MCP; `mcp_probe_url_routed` resta), `_helpers.py` di `cli/inspect`.

## [1.53.0] - 2026-09-27

### Added

- **OECD SDMX plugin**: supporto completo per l'API OECD (sdmx.oecd.org). Nuovi metodi `_is_oecd()`, `_oecd_dim_ids()`, `_fetch_oecd()`. Usa `format=csvfilewithlabels` (best practice OECD) per CSV con codici + label. Recupera il conteggio delle dimensioni dalla datastructure XML per costruire la key corretta. Gestione rate limiting (60 req/ora) via lab_connectors. Aggiornati `_fetch_utils.py` e `scaffold/sources.py` per riconoscere le agenzie OECD.

## [1.52.0] - 2026-09-17

### Added

- **Comando `toolkit validate`** (PR #482): validazione standalone degli output di layer senza rilanciare la pipeline. Legge parquet/metadata da disco e applica le regole di validazione definite in dataset.yml. Supporta `--layer`, `--year`, `--years`, `--json`. Output CLI mostra errori/warnings inline con `✗`/`⚠`.

### Changed

- **Decomposizione `cmd_run.py` orchestrator** (PR #482): estratte `resolve_run_context` (deduplica config+sampling), `resolve_and_run_support` (support orchestration in `core/support.py`), `_execute_layer`拆 da closure con `nonlocal` a 3 funzioni pure (`_execute_layer`, `_validate_layer`, `_apply_validation_gate`). `RunContextError` dedicata per propagare il context anche in caso di eccezione.
- **Output CLI `toolkit run` migliorato** (PR #482): errori e warnings di validazione mostrati inline (`✗`/`⚠`), dettagli per layer (row count, col count, tables, rules).
- **MCP: reduce noise** (PR #478): strip nulls, fix bugs, unify errors.
- **Cleanup codice morto** (PR #479): rimossi alias legacy, duplicazioni, modernizzazione typing.
- **Test cleanup** (PR #480): rimossi test comfort, consolidamento ridondanze, fix 2 test lenti.

### Fixed

- **duckdb_read: `union_by_name`** (PR #481): skip quando colonne sono esplicite + supporto glob multi-anno.

## [1.51.0] - 2026-08-26

### Added

- **Timeout configurabile per source `script`** (PR #475): `raw.sources[].client.timeout` (default 600s) — abilita harvest lunghi via script (es. inPA: OPEN ~13 min, CLOSED ~17 min) che prima venivano uccisi dal limite fisso. Fix a livello config: `RawConfig.to_dict`/`RawSourceConfig.to_dict` ricostruiscono il blocco `client` annidato (prima `asdict` lo appiattiva e i plugin vedevano un client vuoto). Test di regressione che prende la regressione vera (script con `sleep 5` + timeout 1s → `TimeoutExpired`).

### Changed

- **Toolkit lean — rimozione codice morto e consolidamento moduli** (PR #476): rimossi reader/plugin/utility non usati, consolidati moduli duplicati (es. `read_sql_utils`).
- **Refactor scaffold `full.py`** (PR #477): semplificazione con `yaml_dumps`, dependency inversion, `required_columns` complete in robust mode.
- **MCP: 16 → 5 tool aggregati** (PR #474): `dataset`, `query`, `pipeline`, `source`, `contract` al posto dei singoli wrapper.
- **Sparql: paginazione robusta** (PR #472): keyset + retry anti-troncamento + docs.

### Fixed

- **Timeout script source** (PR #475): vedi Added — harvest lunghi non venivano più uccisi.

## [1.50.0] - 2026-08-12

### Added

- **Registry snello** (PR #469): il registry è un catalogo di discovery, non un report di esecuzione. Rimossi i blocchi orfani mai letti dai consumer: `datasets[].run` e `marts[].run` (lo stato operativo vive in `signals[].run`), `years`, `registry_source`, `summary` top-level, `entities.generated_from/summary`, campi mart non usati, contenuto embeddato di `codelists` (resta la lista nomi, le righe si leggono dal CSV del repo on-demand). Fix qualità: role colonne derivato da `semantic_type` (year → dimension, non metric), dedup tags, conteggio codelists corretto nel reader. Registry dei 6 repo dati rigenerati: eurostat -69% (498KB→155KB).
- **Column-values on-demand** (PR #469): nuovo dominio `build_column_values_profile` (cardinalità HyperLogLog, null, top-N per colonna dimensionale) + CLI `toolkit column-values`. Esposizione MCP senza nuovo tool: flag `profile` (default False) su `toolkit_dataset_overview`.
- **memory_limit DuckDB configurabile per dataset** (PR #470): blocco opzionale `duckdb.memory_limit` nel dataset.yml per dataset con join pesanti nel clean (OOM a 2GB su >4M righe). Gerarchia: default lab 2GB → `duckdb.memory_limit` → env `DUCKDB_MEMORY_LIMIT` (PR lab-connectors #76). Documentato in `docs/config-schema.md`.

## [1.49.4] - 2026-08-10

### Added

- **Comando `toolkit registry build`** (PR #468): genera `registry.json` del repo corrente senza wrapper per-repo. Scopre le sezioni dati per convenzione (`repo_dataset_dirs`), deriva `source_repo` dal git remote, legge existing con `datasets+marts+signals` → **fix del bug #465** (i wrapper legacy non passavano `marts` → i run dei mart sparivano a ogni rigenerazione CI). PathContract via flag (`--prefix`, `--flat`), dry-run di default. Sostituisce i 6 `scripts/build_registry.py` dei repo.

### Changed

- **Ordine chiavi canonico nel registry** (PR #468): `_canonicalize_registry` in `build_registry` dopo `_merge_existing_runs` — ordine deterministico per datasets/marts/signals. Prima l'ordine di inserimento del dict variava a ogni rigenerazione → PR post-merge illeggibili (#815/#817).
- **Drop fallback legacy reader** (PR #468): rimossi `_load_legacy`, `LEGACY_TO_SECTION`; `load_repo_registry` ora ritorna solo `dict | None` (niente più `is_legacy`). Tutti i repo hanno `registry.json` dopo la #818, il fallback era codice morto.

## [1.49.3] - 2026-08-10

### Fixed

- **clean read default mode** (PR #467): `CleanReadConfig.mode` default tornato a `None` (→ `latest`), non `explicit`. Il refactor dataclass (#435) aveva impostato `mode='explicit'` + `include=[]` → ogni candidate senza `read.mode` esplicito falliva con `No CLEAN input files matched clean.read.include: []`.

### Refactored

- **Fallback run centralizzato** (PR #466): `_merge_existing_runs` in `build_registry` ripopola i run mancanti (datasets/marts/signals) da existing in UN pass. Rimossi i fallback duplicati da `build_signals` (`existing_signals`) e `build_clean_catalog` (`old.run`) — `build_mart_catalog` ora coperto (i run dei mart non sparivano più in CI).

## [1.49.2] - 2026-08-10

### Fixed

- **clean_catalog preserva il run storico dall'existing** (PR #465): il blocco `run` era derivato solo dal run record locale — in CI post-merge i dataset non rieseguiti perdevano il run a ogni rigenerazione (emerso dal dispatch su comuni-master). Ora, se il run locale manca, si preserva `existing[].run` (stesso pattern di `build_signals`); il run locale vince sempre.

### Removed

- **check-gcs** (PR #465): `derive_mode="check-gcs"`/`check_gcs` e `_check_gcs_locations` rimossi da `build_clean_catalog`/`build_registry` — segnale informativo non bloccante (derive=warning), nessun consumer lo usa, DI è passato a `gsutil rsync`.

## [1.49.0] - 2026-08-08

### Changed

- **Fusion registry (ADR)** (PR #453): gli artifact registry per repo passano da 5 file separati (clean_catalog, mart_catalog, pipeline_signals, codelists, entity_graph) a **UN `registry.json`** con sezioni (datasets/marts/signals/codelists/entities) + `registry.schema.json` unico. Reader/CLI/MCP con fallback legacy sui vecchi file (i repo non migrati continuano a funzionare).
- **Drop del `gcs_manifest`** dal resolver (PR #453): `source='gcs'` legge i registry.json committati (path GCS esatti per repo). Risolve il bug `slug=parts[0]` che assegnava lo slug "eurostat" a 224 file del layout con prefisso org. `manifest_url` accettato ma non più usato (compat di firma).
- **`existing_signals`** (PR #453): `build_signals` preserva il blocco `run` dal signals committato quando il run locale manca (CI post-merge) — stesso pattern di `existing_catalog`; il run locale vince.

### Removed

- Schemi legacy `clean_catalog`/`mart_catalog`/`pipeline_signals`/`codelists`/`run.schema.json` (doppia validazione eliminata, -972 righe).

## [1.48.2] - 2026-08-07

### Fixed

- **Resolver: scan parquet multi-repo** (emerso dalle prove MCP su eurostat): `_scan_workspace_parquets` scansionava solo `dataset-incubator/` — i parquet dei repo esterni (eurostat, dcl-bologna) non erano visibili → `dataset_overview`/`describe_slug` rispondevano `parquet_not_found` anche con i parquet locali presenti. Ora scansiona tutte le dir di primo livello del workspace (stesso pattern di `_scan_committed_catalogs`). Nota: il server MCP cachea il resolver per istanza — va riavviato per riflettere il fix.

## [1.48.1] - 2026-08-07

### Fixed

- **Schema registry: enum run.status incompleto** (emerso dal wrapper DI): gli schemi `run`, `pipeline_signals`, `mart_catalog`, `clean_catalog` ammettevano solo `SUCCESS/FAILED/PENDING/SKIPPED`, ma il run_state del toolkit produce anche `RUNNING` e `DRY_RUN` → il builder rifiutava i catalog con run parziali/dry. Allineato l'enum al vocabolario reale (`toolkit/core/run_records.py`).

## [1.48.0] - 2026-08-07

### Added

- **Profilo Eurostat (ESTAT) in `SdmxSource`** (PR #450): fetch TSV wide con unpivot e flag, constraints SDMX-JSON 2.0, `fetch_codelist` con annotations NUTS, scout dataflow ESTAT + scaffold `agency: ESTAT`, `version` opzionale per sdmx. Fix `sniff_decimal` field-aware.
- **Support unificati — ADR-005** (PR #451): `support[].type` (`dataset`/`codelist`/`file`), orchestrazione ensure (skip-if-exists + materializzazione per tipo), placeholder `{support.NAME.clean|mart.TABLE|path}`, flag `--refresh-support`. `mypy toolkit/` pulito al 100%.
- **Modulo registry condiviso** (PR #452): `toolkit.registry` — builder di `clean_catalog`/`mart_catalog`/`pipeline_signals`/`codelists` (derive locale + check-gcs + existing_catalog), schemi JSON standard, `semantic_types.yaml` condiviso, reader CLI (`toolkit registry list/show`) e MCP (`registry_list/show`), find semantico nel resolver.

# Changelog

All notable changes to this project will be documented in this file.

## [1.47.2] - 2026-08-02

### Fixed

- **Validazione mart multi-year (`mart.tables[].years`)** (PR #446, issue #445): un candidate con tabelle mart multi-year non poteva completare il run — la validazione per-anno falliva (`Missing required MART tables`) e il passaggio multi-year non partiva mai. Ora:
  - la validazione per-anno esclude le tabelle con `years` (prodotte a livello dataset);
  - `run_mart_multi_year` valida le tabelle prodotte (applica `table_rules`/`required_tables`);
  - candidate con solo tabelle multi-year registrano validazione mart "skipped" (non falliscono il run);
  - il path resolver espone le tabelle multi-year a livello dataset, quindi readiness/summary non segnalano più `mart_outputs_missing`.

## [1.17.0] - 2026-05-29

### Changed

- **Centralizzati tutti i path artifact in `core/paths.py`**: validation, profile e metadata nei layer raw/clean/mart ora referenziano costanti invece di stringhe letterali (PR #298).
- **review-readiness arricchito**: ora include `validation_msgs` (primi 3 errori/warning reali per layer), profilo raw e statistiche di transizione. Integrato in `run full` e MCP `toolkit_review_readiness` (PR #296).
- **Regole validazione centralizzate**: `core/column_rules.py` come posizione canonica per `check_not_null`, `check_primary_key`, `check_ranges`, `check_max_null_pct`. Utility SQL (`q_ident`, `sql_path`, `quote_list`) in `core/sql_utils.py` (PR #295).

### Fixed

- **`list_candidates` MCP usava root hardcoded**: ora legge il campo `root` dal dataset.yml, risolvendo `has_clean=False` per la maggior parte dei candidati (PR #297).

## [1.18.0] - 2026-05-29

### Changed

- **Backward-compat cleanup**: rimossi 9 artefatti backward-compat (shim `mcp/contracts.py`, alias `build_profile_hints`, re-export `run_context`, stub CLI `cross_year` e `inspect url`, MCP aliases `toolkit_show_schema`/`toolkit_raw_profile`, `block_url_direct`, scaffold re-export da `scout`). Netto -140 righe (PR #300).
- **MCP tool names allineati a CLI**: `toolkit_show_schema` → `toolkit_inspect_schema`, `toolkit_raw_profile` → `toolkit_inspect_profile`. Help comandi `run` arricchito con docstring specifici per step (PR #299).

## [1.25.0] - 2026-06-05

### Added

- **`align_by_header` in `clean.read`**: nuovo flag che attiva l'allineamento delle righe CSV per nome colonna invece che per posizione. Colonne attese ma assenti nell'header → stringa vuota; colonne extra → ignorate; ordine diverso → riallineato. Richiede `normalize_rows_to_columns: true` e `header: true`. Risolve schema drift con colonne intermedie che appaiono/scompaiono tra anni (PR #329).

### Changed

- Bump versione: 1.24.0 → 1.25.0

## [Unreleased]

### Added

- **`sql/macros.sql` — standard DuckDB macros per il layer CLEAN** (PR #416).

## [1.45.0] - 2026-07-21

### Added

- **`sql/macros.sql` — standard DuckDB macros per il layer CLEAN** (PR #416).
  7 macro precaricate automaticamente in ogni clean.sql:
  `normalize_string`, `cast_int`, `cast_bigint`, `cast_double`,
  `normalize_italian_number`, `normalize_italian_integer`, `decode_flag`,
  `remove_dot_thousands`. Documentazione in `docs/standard-macros.md`.
- **`core/normalize.py` — utility preprocessing centralizzate**: `normalize_number` (normalizza numeri formato italiano), `normalize_columns_map` (mapping colonne via regex), e `decode_bytes`/`decode_csv_bytes` (decodifica multi-encoding con fallback). Rimpiazza 13 copie identiche nei candidate di dataset-incubator (PR #411).
- **HTTP centralizzato su `lab_connectors.http`**: `http_file`, `ckan`, `sdmx` e `inspect url` ora usano `HttpClient` invece di `requests.get` diretto, con retry, SSL fallback e timeout uniformi (PR #232, #233, #234, #235).
- `lab-connectors` aggiunto come dipendenza core (git URL in `pyproject.toml`).

### Removed

- Legacy config forms below no longer emit deprecation warnings and now fail with explicit config errors:
  - `bq`
  - `raw.source`
  - `raw.sources[].plugin`
  - `raw.sources[].id`
  - scalar `clean.read`
  - `clean.read.csv.*`
  - `clean.sql_path`
  - `mart.sql_dir`

## [1.1.0] - 2026-03-02

### Added

- Runtime boundaries documentation clarifying core, advanced and compatibility-only toolkit surfaces.
- RAW profile hints in metadata for lightweight diagnostics during normal RAW runs.
- Pytest markers and a more explicit split between fast tests and heavier smoke-like checks.

### Changed

- Reduced the runtime surface area by removing peripheral experimental helpers and non-core shims.
- Refined CLEAN input selection, DuckDB read flow and orchestration to make the RAW -> CLEAN bridge more predictable.
- Refreshed smoke and profiling documentation around the supported operational workflow.
- Clarified manifest and metadata writing so runtime artifacts better reflect actual layer outputs.

### Removed

- Deprecated core import shims that no longer belonged to the stable runtime contract.
- Frozen helper surfaces such as `gen-sql` and peripheral experimental plugins.
- Obsolete validator/helper modules that duplicated the current runtime path.

## [1.0.0] - 2026-02-28

### Added

- Typed configuration models with Pydantic v2 for `dataset.yml`.
- End-to-end smoke tests for tiny CSV and local ZIP extraction flows.
- Install and CLI smoke script for clean-environment verification.
- Configuration schema documentation with minimal and full examples.
- Centralized config deprecation policy with `DCL001` to `DCL013` warning codes.
- `--strict-config` CLI option and `config.strict` config switch.
- Explicit built-in plugin registry with strict/non-strict handling for optional plugins.
- Coverage reporting in CI with XML artifact upload and fail-under threshold.
- Release changelog.

### Changed

- `load_config()` now parses through typed config models while preserving the current consumer API.
- Validation specs for CLEAN and MART now rely on typed rule structures instead of ad hoc runtime coercion.
- CI now runs as an OS and Python matrix for Ubuntu and Windows on Python 3.10 and 3.11.
- CI now publishes `coverage.xml` artifacts and enforces minimum package coverage.
- Packaging version is now sourced from [toolkit/version.py](/c:/Users/gabry/OneDrive/Desktop/test-git/toolkit/toolkit/version.py).

### Fixed

- Boolean-like config values such as `"false"` and `"0"` no longer evaluate incorrectly as truthy.
- List-like validation fields no longer degrade into character-by-character lists when given as strings.
- CLEAN and MART validation runners no longer attempt to validate unrelated config keys against strict validation specs.
- CLI strict-config handling no longer misinterprets Typer option metadata as enabled strict mode.
- DuckDB connections in CLEAN and MART are always closed, avoiding Windows file-lock issues on produced parquet files.
- `resume` now verifies previous-layer artifacts before resuming and supports explicit restart from a chosen layer.
- Documentation and canonical examples no longer rely on deprecated `raw.source`.

### Deprecated

- `raw.source` in favor of `raw.sources`
- `raw.sources[].plugin` in favor of `raw.sources[].type`
- `raw.sources[].id` in favor of `raw.sources[].name`
- scalar `clean.read` in favor of `clean.read.source`
- `clean.read.csv.*` in favor of `clean.read.*`
