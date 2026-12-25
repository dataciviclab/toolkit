# Advanced Workflows

Questa nota raccoglie i flussi e le opzioni del toolkit che restano supportati, ma non fanno parte del percorso canonico dei repo dataset clonati dal template.

Percorso canonico:

- `toolkit run --config dataset.yml`
- `toolkit inspect -c dataset.yml`
- `toolkit inspect config -c dataset.yml`
- notebook locali che leggono output e metadata sotto `root/data/...`

Questa categoria include anche tooling di supporto che non va confuso con il runtime principale del toolkit:

- `toolkit inspect config -l raw -m profile` (legge il profilo; `--regenerate-profile` per rigenerarlo)
- run parziali per layer

## Quando usare cosa

Regola pratica:

- se stai eseguendo un dataset per la prima volta, parti da `toolkit run`
- se hai cambiato fonte, anni, extractor, `dataset.yml` o il perimetro del RAW,
  torna a `toolkit run`
- se hai cambiato `clean.sql` o la logica `clean.read`, riparti da
  `toolkit run clean` e poi `toolkit run mart`
- se hai toccato solo SQL `mart`, preferisci `toolkit run mart`
- se hai aggiunto o modificato solo tabelle multi-anno, aggiungi/aggiorna
  `years: [...]` nella tabella `mart`
- se un run si interrompe ma il run record e gli artefatti precedenti sono
  ancora coerenti, riparti dal layer successivo con `toolkit run clean` o
  `toolkit run mart`
- se hai toccato solo notebook, docs o script locali del repo dataset, non
  rilanciare la pipeline per default

Matrice minima:

| Tipo di modifica | Comando consigliato |
|---|---|
| prima esecuzione del dataset | `toolkit run --config dataset.yml` |
| cambio fonte o perimetro anni | `toolkit run --config dataset.yml` |
| cambio `dataset.yml` con impatto su input/layer | `toolkit run --config dataset.yml` |
| cambio `clean.sql` o `clean.read` | `toolkit run clean --config dataset.yml` poi `toolkit run mart --config dataset.yml` |
| cambio solo `mart.sql` | `toolkit run mart --config dataset.yml` |
| cambio solo tabella multi-anno | `toolkit run mart --config dataset.yml` |
| run interrotto a metà con run record/artifacts coerenti | `toolkit run clean --config dataset.yml` (o `run mart` se clean è a posto) |
| cambio solo notebook/docs | nessun rerun automatico |

Il toolkit non impone di cancellare `raw/`, `clean/`, `mart/` tra un
run e l'altro. Negli ambienti di lavoro questi output possono restare come
cache locale finché il loro perimetro è ancora coerente con la config e con
il layer che stai rieseguendo.

In pratica:

- non trattare `run` come default per ogni modifica minima
- non cancellare gli output locali "per pulizia" se non hai cambiato il loro perimetro
- usa i rerun parziali quando il punto di ingresso corretto è chiaro

## Step singoli

Utili per debug o per ripetere solo una parte della pipeline:

```bash
toolkit run raw --config dataset.yml
toolkit run clean --config dataset.yml
toolkit run mart --config dataset.yml
```

Questi comandi non sono il happy path raccomandato per i nuovi repo dataset, ma restano strumenti operativi supportati.

### Batch per fase

Lo stesso step si applica a un batch di config con `--step`:

```bash
toolkit run --batch batch.txt --step raw
toolkit run --batch batch.txt --step clean
toolkit run --batch batch.txt --step mart
```

- `--step` vale solo con `--batch` (default `all`); per un singolo dataset si usano i
  subcomandi `toolkit run raw|clean|mart`.
- `--years` accetta una lista esplicita (`2024,2025`) oppure il token `latest`, che per
  ogni config seleziona `max(dataset.years)`: utile nei batch eterogenei e per gli
  schedule che vogliono solo l'ultimo anno (`toolkit run --batch batch.txt --years latest`).
  `latest` è l'ultimo anno **configurato**, non "ultimo disponibile sulla fonte". Non è
  combinabile con altri anni (`latest,2024` è errore). Con `--batch`, `--year N` equivale a
  `--years N`; `--year` e `--years` insieme sono un errore d'uso.
- Il layer richiesto deve avere gli input in locale: `clean` richiede il RAW, `mart` il
  CLEAN. Se mancano, il toolkit fallisce con l'errore esistente — non c'è fallback
  automatico a `all`.
- Comportamento sui fallimenti invariato: tutte le config vengono eseguite, il Batch
  Report elenca gli esiti e l'exit code è 1 se almeno una fallisce.
- Con `--json` ogni riga del report include `step` (`dataset`, `config`, `step`, `years`,
  `status`, `duration`).

## Validazione SQL prima del run

Due strumenti distinti, con scopi diversi.

### `toolkit run preflight --sql-check` (CI / PR)

Il preflight verifica config, raggiungibilità fonti e — per i CSV `http_file` — scarica un preview con colonne, tipi, righe e warning. Il preview usa `clean.read` e `read_mode` del dataset (quote/escape/columns inclusi), non lo sniff auto; una fonte raggiungibile ma non profilabile rende il preflight `failed`. Con `--sql-check` aggiunge:

- **`sql_syntax`** (bloccante): parse-only di `clean.sql` e dei mart SQL con `json_serialize_sql` di DuckDB. Non serve il RAW e non serve lo schema: intercetta errori di sintassi e riferimenti `{support.NOME}` non dichiarati. I placeholder `{...}` vengono neutralizzati prima del parse, quindi funziona anche in PR dove il support non è materializzato. Gli SQL non serializzabili da DuckDB (es. `PIVOT`) vengono riportati come `skipped`, non come errori.
- **`sql_validation`** (advisory): binding reale contro lo schema del preview, solo quando il preview restituisce colonne (CSV/TSV `http_file`). Non cambia lo `status`: per `sdmx`, `script`, `local_file`, `ckan` e formati non CSV lo schema della fonte non è noto prima del run.

```bash
toolkit run preflight --config dataset.yml --sql-check
toolkit run preflight --config dataset.yml --sql-check --json
```

In CI conviene bloccare sulla sintassi (deterministica) e lasciare il binding advisory: l'euristica senza schema produce falsi negativi su SQL validi.

### `toolkit run preflight --sql-only` (gate CI senza rete)

Per il solo verdetto bloccante aggiungi `--sql-only`: salta probe e preview, `sources` resta vuoto e `sql_validation` pure. Fa **solo** config check + `sql_syntax`, senza alcuna richiesta HTTP.

```bash
toolkit run preflight --config dataset.yml --sql-check --sql-only --json
```

Il tempo non dipende più dalle fonti: su `open-inps/inps-bilancio-gestionale` (4 source con ~15 s di latenza ciascuna) il gate passa da ~157 s a **meno di 1 s**. `--sql-only` implica `--sql-check`: non esiste un "sql-only" che non verifichi il SQL.

È il comando giusto per lo step bloccante della CI. Il binding advisory (`sql_validation`) richiede il preview e quindi la rete: va in un job separato o non bloccante.

### Preflight su più config (`--batch`)

`run preflight` accetta `--batch FILE` (stessa lista di `dataset.yml` di `run --batch`)
e aggrega il verdetto in un unico report:

```bash
toolkit run preflight --batch batch.txt --sql-only --sql-check --json
```

- Esegue tutte le config in sequenza, continua sui fallimenti ed esce 1 se almeno una
  fallisce (stessa policy di `run --batch`).
- Con `--json` restituisce `summary{total,passed,failed}`, `rows[]` e `failures[]`:
  ogni riga ha `dataset`, `config`, `years`, `status` (`SUCCESS`/`FAILED`), `duration`,
  `config_ok`, `sql_syntax_ok`, `sources_unreachable`. `failures` elenca le eccezioni
  (es. config non caricabile); i fallimenti di config/SQL restano nelle righe.
- In output umano, dopo la tabella, i fallimenti riportano gli errori di `config:` e `sql:`.
- `--batch` e `--config` sono alternativi (errore d'uso se passati insieme).

### `toolkit run --dry-run` (locale)

Stampa il piano di esecuzione e valida il binding senza eseguire i layer. Senza schema reale costruisce un `raw_input` sintetico, inferendo le colonne dagli errori del binder e provando i tipi in cascata (`read.columns` → `VARCHAR` → `INTEGER` → `TIMESTAMP`). È utile per una verifica veloce in locale, ma non è un gate affidabile: su SQL che mescolano stringhe e numerici, o che usano `SELECT COLUMNS('regex')`, può fallire pur essendo valido. Quando i tipi sono noti (`clean.read.columns` con tipo, preview, profilo) la validazione diventa deterministica.

Attenzione: il dry-run scrive un run record per anno (`status: DRY_RUN`) in `root/data/_runs`, quindi compare in `toolkit inspect runs`.

## Profile RAW

`toolkit inspect config -c dataset.yml -l raw -m profile` legge il profilo diagnostico RAW (encoding, delimitatore, colonne, statistiche). Per rigenerarlo usa `--regenerate-profile` (scrive `raw_profile.json`). L'ispezione senza flag e' read-only.

Artefatti principali:

- `raw/<dataset>/<year>/_profile/raw_profile.json`
- `raw/<dataset>/<year>/_profile/suggested_read.yml` (non più prodotto, leggibile come fallback se presente da run precedenti)

Nota pratica:

- `run raw` scrive già un profilo leggero e conservativo quando il file primario è profilabile
- `inspect config -l raw -m profile` legge il profilo con output CLI leggibile, utile per debug rapido (`--regenerate-profile` per riscriverlo)

`raw_profile.json` è il nome canonico del profilo RAW. `profile.json` non è più scritto.

## Universal Profiling (`toolkit profile config`)

Comando sottile sopra l'engine DuckDB in `core/layer_profile.py` e gli adapter in `domain/profiling.py`:

```bash
toolkit profile config -c anzianita --layer clean
toolkit profile config -c anzianita --layer mart --table mart_sintesi
toolkit profile config -c pnrr_progetti --layer raw --json
```

- Layer: `raw` (stessa pipeline di lettura del CLEAN: `clean.read` effettivo per anno, `read_by_year` incluso, e `read_mode`), `clean` (parquet dell'anno), `mart` (tabella annuale o flat multi-anno; `--table` necessario se più tabelle).
- Output: contratto JSON versionato `table_profile` (`profile_schema_version: 1`) con struttura, ruoli colonna, null/stringhe vuote, cardinalità, statistiche numeriche, top-N, chiavi/duplicati, `notes`; `--json` per automazioni, output leggibile di default.
- Standard/deep: `--depth standard` (default) è economico; `--depth deep` calcola mediana/quantili solo su `--deep-columns` (o `--columns`) e duplicati di riga solo con `--include-duplicates` entro `duplicate_row_limit`.
- Unicità: `cardinality.unique` è espresso solo quando la cardinalità è verificata esatta (`mode: exact`); con `APPROX_COUNT_DISTINCT` resta `null` con motivo `approx_distinct`. Le chiavi configurate (`duplicates.keys[].unique`) sono sempre verificate esattamente (`mode: exact`).
- Nessuna scrittura di default: `--out <file>` scrive il JSON; `timings` separa `prepare_seconds` (preparazione relazione/lettura RAW) da `profile_seconds` (engine).
- Costi: su parquet CLEAN/MART il profiling è sotto il secondo; su RAW grandi il costo dominante può essere la preparazione della relazione (es. XLSX/CSV molto grandi), non l'engine.

## CLEAN read e input selection

Opzioni utili ma avanzate:

- `clean.read.mode`: `explicit | latest | largest | all`
- `clean.read.include`
- `clean.read.glob`
- `clean.read.prefer_from_raw_run`
- `clean.read.allow_ambiguous`
- `clean.read.source`: `auto | config_only`
- `clean.read_mode`: `strict | fallback | robust`

Uso consigliato:

- repo dataset nuovi: configurazione esplicita, senza alias legacy
- `inspect config -l raw -m profile` se vuoi vedere il profilo RAW a schermo senza aprire il JSON
- `inspect config --diff` quando vuoi confrontare rapidamente hints e colonne tra piu anni senza aprire a mano i metadata RAW

## Artifact policy

`output.artifacts` non ha più effetto — profiling e SQL renderizzati sono sempre generati.
Il campo è accettato per backward compatibilità ma ignorato.

`legacy_aliases` è stato rimosso — non ha più effetto. Il profiler scrive solo `raw_profile.json`.


## Ingestione incrementale (delta)

Il modello RAW è `fetch-all → overwrite`: ogni fonte è uno snapshot. Per le
fonti **append-only** (stream) il toolkit supporta `raw.sources[].incremental`
con placeholder `{since}` e append del delta — vedi `docs/config-schema.md` e
**ADR-006** (`docs/adr/006-incremental-stream-sources.md`).

Lo stato (baseline) vive nel **data plane**: su runner effimero va ripristinato
prima del run. Senza baseline il fetch è full.

**Stato (2026-11): disponibile, nessun dataset lo usa ancora.** Il contratto è
per fonti **dichiarative** (SPARQL/http) con delta e append esterno al raw. Per
i flussi che fanno il merge **dentro** un parquet (dedup interno allo script,
es. `open-politica/camera-voti` e `senato-votazioni`) resta il `--incremental`
**script-level**: non è lo stesso meccanismo, non sostituirlo. Se entro il
prossimo review trimestrale nessun `dataset.yml` usa `incremental:`, il campo e
il modulo vanno rimossi (`literals`/`EmptyResultError` restano: sono già usati
dal plugin keyset).

Disponibile: `status`/`inspect` espongono profili layer, `compare_layer_profiles`
calcola `row_count_delta`, i report diagnostici mostrano `added_columns`,
`removed_columns`, `type_changes`.

**Fuori scope** (follow-up `#534`): dedup/upsert con regole di conflitto per
rettifiche e annullamenti. Il contratto attuale copre solo append esclusivo.
Per una v1 di merge stateful su payload che cambiano (es. ANAC/OCDS) servono
ancora verifiche su dati reali: chiave operativa stabile e regole di conflitto.

## Compat legacy

Per i repo nuovi:

- usa la shape canonica documentata in [config-schema.md](./config-schema.md)
- non basarti su alias o campi legacy nei notebook e negli script del repo dataset
