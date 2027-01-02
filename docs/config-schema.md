# Config Schema

Questa pagina descrive il contratto effettivo di `dataset.yml` dopo l'introduzione del modello tipizzato.

I path relativi sono sempre risolti rispetto alla directory che contiene `dataset.yml`.

## Top-level

| Campo | Tipo | Obbligatorio | Note |
|---|---|---|---|
| `schema_version` | `int` | no | default `1` |
| `root` | `string \| null` | no | se assente: `DCL_ROOT`, altrimenti directory del `dataset.yml` |
| `dataset` | `object` | si | include `name`, `years`; `dataset.name` è l'identità canonica |
| `slug` | `string` | no | consentito solo se identico a `dataset.name`; un valore diverso produce `schema.slug_mismatch`. La directory che contiene `dataset.yml` è solo un contenitore, non l'identità |
| `raw` | `object` | no | configurazione acquisizione RAW |
| `clean` | `object` | no | configurazione CLEAN |
| `mart` | `object` | no | configurazione MART |
| `cross_year` | `object` | no | ⛔ rimosso — usa `mart.tables[].years` |
| `config` | `object` | no | policy parser config |
| `validation` | `object` | no | solo opzioni globali del validation gate |
| `output` | `object` | no | policy artefatti |
| `duckdb` | `object` | no | configurazione motore DuckDB (es. `memory_limit`) |

## dataset

| Campo | Tipo | Default |
|---|---|---|
| `dataset.name` | `string` | nessuno |
| `dataset.years` | `list[int]` | nessuno |
| `dataset.tags` | `list[string]` | `[]` |
| `dataset.category` | `string \| null` | `null` |
| `dataset.time_coverage` | `{start_year: int, end_year: int} \| null` | `null` |

`time_coverage` dichiara l'intervallo temporale del contenuto (non degli anni di
run). Esposto dal `dataset_loader` (manifest) e dal layer tool per la
catalogazione; usato dai candidate per serie storiche (es. `ga-sentenze`:
2023-2026). Opzionale ma raccomandato per serie storiche.

## raw

| Campo | Tipo | Default |
|---|---|---|
| `raw.enabled` | `bool` | `true` |
| `raw.output_policy` | `overwrite \| versioned` | `versioned` |
| `raw.extractor.type` | `identity \| unzip_all \| unzip_first \| unzip_first_csv` | `identity` |
| `raw.extractor.args` | `object` | `{}` |
| `raw.sources` | `list[RawSource]` | `[]` |

`raw.enabled: false` = **compose senza RAW**. Gli input sono gli artefatti già
pubblicati dichiarati in `support:`; il CLEAN non crea `raw_input` e un SQL che
lo referenzia fallisce con un errore esplicito. Richiede `clean.sql` (il compose
integra i support in un parquet locale, non salta direttamente al MART) e non
ammette `raw.sources`. Non è un default implicito: un dataset con
`raw.sources: []` dimenticato continua a fallire come prima.

```yaml
raw:
  enabled: false
clean:
  sql: "sql/clean.sql"   # SELECT ... FROM read_parquet('{support.src.path}')
support:
  - name: "src"
    type: external
    repo: "open-politica"
    slug: "persone"
    layer: mart
    table: "mart_persone"
```

Il CLEAN di un compose (e il MART di un compose mart-only) registra i `support`
in `metadata.inputs` (`support`, `origin` per gli external, `sha256` per i file
locali): `toolkit inspect provenance` mostra le fonti invece di fermarsi con
`inputs` vuoto. Gli external restano
senza `sha256` finché non vengono materializzati; con la cache il clean metadata
registra `origin` = URL della fonte (per gli external GCS l'**URI canonico**
`gs://bucket/key`, stabile anche se l'URL effettivo è firmato) e `sha256` =
checksum del sidecar, quindi la provenienza non pubblica path locali né URL
firmati effimeri. Con `clean.read` presente il toolkit
avvisa che è ignorato (non c'è `raw_input` da leggere). `materialize` è solo
per `type: external`.

`RawSource`:

| Campo | Tipo | Default |
|---|---|---|
| `name` | `string \| null` | `null` |
| `type` | `string` | `http_file` |
| `client` | `ClientConfig` | `{}` |
| `args` | `object` | `{}` |
| `extractor` | `object \| null` | `null` |
| `primary` | `bool` | `false` |
| `incremental` | `object \| null` | `null` |
| `freshness` | `probe \| null` | `null` |

`ClientConfig` shape minima:

| Campo | Tipo | Default |
|---|---|---|
| `timeout` | `int \| null` | `null` |
| `retries` | `int \| null` | `null` |
| `user_agent` | `string \| null` | `null` |
| `headers` | `dict[string,string] \| null` | `null` |
| `force_proxy` | `bool \| null` | `null` |

`client.force_proxy` è supportato **solo per `type: ckan`**: con `true` le
richieste CKAN (API, download e probe preflight) passano da subito su
`BLOCKED_SOURCE_PROXY` (se impostata nell'ambiente), senza attendere il timeout
diretto; utile per host irraggiungibili dall'egress CI (es. MUR/USTAT). Senza
la variabile env il comportamento resta diretto. Il campo su altri tipi fonte
è rifiutato in validazione.

`raw.sources[].args` e `raw.extractor.args` devono essere sempre oggetti YAML, non liste o stringhe.

Per `type: script` le chiavi ammesse in `args` sono validate al load:

| Campo | Tipo | Obbligatorio | Note |
|---|---|---|---|
| `command` | `string` | sì | comando shell, può contenere `{year}` |
| `output` | `string` | sì | file prodotto relativo alla directory del candidate, confinato sotto di essa |
| `filename` | `string` | no | nome del file in RAW `out/` |
| `upstream_url` | `string` | no | metadata letto da source-observatory per il drift del source catalog |

Chiavi sconosciute, valori vuoti/non stringa o `command`/`output` mancanti sono
un errore esplicito. Il tipo resta disabilitato di default
(`TOOLKIT_ALLOW_SCRIPT_SOURCE=1`).

Per `type: script` sono ammessi anche due campi top-level sulla sorgente:

| Campo | Tipo | Default | Note |
|---|---|---|---|
| `purpose` | enum | `null` | scopo dichiarato; in v0 opzionale (`validate config` avvisa se manca) |
| `reason` | `string` | `null` | motivo breve in testo libero (es. perché non basta un tipo nativo) |

Valori `purpose`: `archive_select`, `multi_source_union`, `split_parts_join`,
`multi_url`, `api_harvest`, `url_discovery`, `format_parse`, `web_flow`,
`chunked_download`, `other`. Su tipi diversi da `script` questi campi sono
rifiutati.

### Provenienza `script`: dettagli runtime e manifest

Per ogni sorgente `script` il RAW metadata (`raw/<dataset>/<year>/metadata.json`)
registra in `source_provenance.<source_name>` i dettagli di esecuzione:
`command`, `cwd`, `output`, `returncode`, `duration_seconds`, `timeout_seconds`,
`script_files` (hash degli eventuali file di codice dichiarati) e `manifest`.

Il subprocess riceve la variabile `TOOLKIT_SCRIPT_MANIFEST=<path>`: se lo
script scrive lì un JSON valido, il toolkit lo valida e lo include nel
metadata; se non lo scrive il run funziona come prima (`manifest.status:
absent`). Campi ammessi:

```json
{
  "inputs": [{"url": "https://...", "file": "...", "bytes": 0, "sha256": "...", "rows": 0}],
  "output_rows": 0,
  "transformations": [{"op": "select_entries", "detail": "..."}],
  "source_files": ["preprocess.py"],
  "warnings": []
}
```

Per scrivere il manifest dagli script senza duplicare JSON/OS si può usare
`toolkit.core.script_manifest.write_script_manifest(inputs=..., output_rows=...,
transformations=..., source_files=..., warnings=...)`: senza la variabile
`TOOLKIT_SCRIPT_MANIFEST` è un no-op.

Gli URL `inputs[].url` dichiarati nel manifest entrano in `source_urls` del
run record (usati da `inspect provenance`). `source_files` sono path relativi
alla directory del candidate (possono usare `../` per helper condivisi del
repo, non path assoluti) e hashati (`sha256`). Manifest malformato, chiavi
ignote o file inesistenti/assoluti → errore esplicito del fetch. Chiavi
ammesse: `inputs` (voci con sole chiavi `url`/`file`/`bytes`/`sha256`/`rows`),
`output_rows`, `transformations`, `source_files`, `warnings`.

### Fetch incrementale (`raw.sources[].incremental`)

Per le fonti **append-only** (stream: voti, atti, interventi) il toolkit può
estrarre solo il delta invece di rifare il full. Assente = `full` (default,
backward compatible). Richiede `raw.output_policy: overwrite` (baseline stabile
allo stesso path).

| Campo | Tipo | Obbligatorio | Descrizione |
|---|---|---|---|
| `key_expr` | `string` | sì | espressione SPARQL del filtro (es. `STR(?data)`) |
| `key_column` | `string` | sì | colonna del raw esistente da cui leggere il watermark |
| `key_literal` | `auto \| uri \| string \| number` | no (`auto`) | come rendere il watermark nel filtro |

Semantica: il watermark è il **valore massimo** di `key_column` nel raw
esistente (la baseline). Il placeholder `{since}` nella query viene sostituito
con `FILTER(key_expr > <watermark>)` — o con la stringa vuota se la baseline non
esiste (→ full). Il delta viene **accodato** al raw esistente, preservando
byte-per-byte le righe storiche.

`{since}` è **obbligatorio** nella query: senza, il full verrebbe accodato al
baseline (validato al load, non solo al run). Usa `key_expr: "STR(?data)"` se la
proprietà è un `xsd:date` (confronto con stringa).

La baseline è il file raw scritto dallo stesso source (con `filename` esplicito
i `{year}` sono già sostituiti): deve esistere nel checkout. Su runner effimero
va ripristinata prima del run (stato nel data plane — ADR-006, PR #535). Senza
baseline il run è corretto ma full.

Delta vuoto (nessuna riga nuova) = **no-op**: il run riesce e il raw resta
invariato. Solo un full vuoto (senza baseline) resta un errore.

Scope: **append-only**. La query deve filtrare in modo esclusivo (`>`). Dedup e
upsert (rettifiche, annullamenti) sono fuori scope (follow-up #534). Limite noto:
le righe con `key == max` pubblicate *dopo* il run sono perse (batch con la
stessa data).

### Fingerprint della fonte (`raw.sources[].freshness`)

Due comportamenti distinti, entrambi registrati in
`data/raw/<dataset>/<year>/metadata.json` sotto `fingerprints.<name>`:

| Modalità | Cosa evita | Tipi |
|---|---|---|
| assente (default) | riscrittura a byte identici | tutti |
| `probe` | il download quando i validatori HTTP sono invariati | `http_file` |

Con `probe` il toolkit chiede i validatori della fonte (`ETag`,
`Last-Modified`, `Content-Length`) con una HEAD prima del fetch. Se coincidono
con quelli del run precedente **e** i file di quel run sono ancora su disco, il
download viene saltato e il raw resta quello già scritto.

```yaml
raw:
  sources:
    - name: anagrafica
      type: http_file
      freshness: probe
      args:
        url: "https://esempio/dati.csv"
        filename: "dati.csv"
```

Regole, dalla più forte alla più debole: `ETag` uguali → invariato;
`Last-Modified` uguali e, se presenti, `Content-Length` uguali → invariato;
senza validatori → **si scarica sempre** ("non lo so" non è "invariato").
Limite noto: `Last-Modified` ha granularità di un secondo.

Indipendentemente da `freshness`, byte identici al run precedente non vengono
riscritti: con `output_policy: versioned` il raw smette di accumulare copie
`file_1`, `file_2`, … a ogni run identico.

Lo stato vive accanto all'artefatto e vale solo con la stessa config **della
fonte** (`source_hash`: tipo, args risolti, extractor effettivo, client,
`output_policy`). Un cambio di args, `filename` o extractor forza il fetch;
cambiare `clean.sql` no. Su checkout fresco il fingerprint non c'è e il run
scarica (corretto, solo più lento): come per `incremental`, il raw non è
persistito nel data plane.

Se il file primario è stato riusato e il `dataset.yml` è identico, anche il
**profilo raw** viene riusato invece di rigenerarlo (`profile.reused: true`):
su un run senza download era il costo dominante. Un cambio di config — anche
solo `clean.read` — riprofila.

Fuori scope: fonti `incremental` (il payload è un delta, non lo snapshot) e run
con `--sample-bytes` (i byte sono un campione).

```yaml
raw:
  output_policy: overwrite
  sources:
    - name: voti_raw
      type: sparql
      args:
        endpoint: https://dati.camera.it/sparql
        accept_format: sparql-results+json
        query: |
          SELECT ?data ?voto WHERE {
            ?voto ocd:data ?data .
            {since}
          }
      incremental:
        key_expr: "STR(?data)"
        key_column: "data"
        key_literal: string
```

Alcuni endpoint Virtuoso ignorano l'header `Accept` e scelgono il formato
solo dal query param `format` (es. `sparql-noipa.mef.gov.it`). In quel caso
aggiungi `format` agli args:

```yaml
- name: noipa_raw
  type: sparql
  args:
    endpoint: https://sparql-noipa.mef.gov.it/sparql
    accept_format: csv
    format: csv          # → ?format=csv, evita la risposta XML
    query: |
      SELECT ?comune ?numero WHERE { ... }
```

Esempio `ckan`:

```yaml
raw:
  sources:
    - name: bdap_lea
      type: ckan
      client:
        timeout: 60
        retries: 2
      args:
        portal_url: https://bdap-opendata.rgs.mef.gov.it/SpodCkanApi/api/3
        dataset_id: "d598ebd9-949d-4214-bb33-cd9c1be08f15"
        resource_id: "33344"
```

Note pratiche per `ckan`:

- il toolkit interroga `resource_show` prima del download
- se `resource_show` non e disponibile o non risolve il file, il toolkit ripiega su `package_show`
- se il portale restituisce un file URL in `http://`, il toolkit lo forza automaticamente a `https://`
- se `filename` non e dichiarato, il toolkit prova a inferire l'estensione dall'URL risolto

`download_all` e `split_resources` (risorse full + delta):

```yaml
raw:
  sources:
    - name: aggiudicazioni
      type: ckan
      extractor:
        type: unzip_all
        args: { only_ext: [".csv"] }
      args:
        portal_url: https://dati.anticorruzione.it/opendata
        dataset_id: aggiudicazioni
        download_all: true
        split_resources: true
```

- `download_all: true` scarica tutte le risorse CSV/ZIP del package (esclude i log)
- con `split_resources: true` produce uno ZIP con **un file per risorsa**, nominato
  `000-<nome>.csv`, `001-<nome>.csv`, ... in ordine di `last_modified`: il nome file
  diventa l'ordine cronologico e va letto con l'extractor `unzip_all`
- senza `split_resources` il comportamento resta quello storico: un unico CSV
  concatenato (`<dataset>_all.csv`)

Serve ai dataset che pubblicano un FULL + delta mensili e in cui la sostituzione
va fatta **per chiave applicativa** (es. per CIG) e non per riga: abilita
`clean.read.source_file: true`, che espone `__source_file` in `raw_input`.

`dataset_ids` (più dataset omogenei, es. una sede per dataset):

```yaml
raw:
  sources:
    - name: openga
      type: ckan
      args:
        portal_url: https://openga.giustizia-amministrativa.it
        dataset_ids:
          - cds-decreti
          - tar-lombardia-milano-decreti
          - tar-lazio-roma-decreti
        prefer_datastore: false
        filename: raw_input.csv
```

- `dataset_ids` è alternativo a `dataset_id`: scarica tutte le risorse CSV/ZIP
  di **ogni** dataset e le concatena in un unico CSV (un solo file RAW)
- l'header è quello del primo dataset; gli header dei successivi vengono rimossi
  solo se **identici** — un header diverso è un errore esplicito, perché
  altrimenti produrrebbe righe disallineate in silenzio
- `on_error: fail` (default) interrompe al primo dataset fallito;
  `on_error: skip` lo salta con un warning e prosegue
- non compatibile con `split_resources`, `sample_bytes`, `resource_id`,
  `resource_name` (sono opzioni per singolo dataset/risorsa)
- l'ordine righe segue l'ordine della lista: usalo per rendere deterministico
  l'output

Esempio `sdmx`:

```yaml
raw:
  sources:
    - name: popolazione_residente
      type: sdmx
      client:
        timeout: 60
        retries: 2
      args:
        agency: IT1
        flow: 22_289
        version: "1.5"
        filters:
          FREQ: A
          REF_AREA: "001001"
          DATA_TYPE: JAN
          SEX: "9"
          AGE: TOTAL
          MARITAL_STATUS: "99"
```

Note pratiche per `sdmx`:

- la `version` e' obbligatoria e deve coincidere con la versione corrente esposta dal dataflow
- non esiste fallback silenzioso a `latest`
- in v1 i `filters` sono supportati solo sulle dimensioni di serie, non su `TIME_PERIOD`
- il filtro temporale va applicato nel layer `clean.sql` (per esempio `WHERE TIME_PERIOD = '2024'`), non in `raw.sources[].args.filters`
- il plugin restituisce un CSV normalizzato con colonne `DIM`, `DIM_label` e `value`

Esempio `http_post_file`:

```yaml
raw:
  sources:
    - name: pensioni_dag
      type: http_post_file
      client:
        timeout: 120
        retries: 2
      args:
        url: "https://datipensioni.mef.gov.it/datipensioni/downloadFile"
        post_data:
          filename: "Dati_Tipo_Pensione_totale.csv"
          categoria: "pensioni"
        filename: "Dati_Tipo_Pensione_totale.csv"
      primary: true
```

Note pratiche per `http_post_file`:

- i parametri del form POST si dichiarano in `args.post_data` come coppie chiave-valore
- il retry è sicuro solo per endpoint idempotenti (download file): per POST non-idempotenti impostare `client.retries: 0`
- il resto del comportamento (infer estensione, extractor, caching) è identico a `http_file`
## clean

| Campo | Tipo | Default |
|---|---|---|
| `clean.sql` | `string` | nessuno | path al file SQL (usa le macro standard — vedi [standard-macros.md](standard-macros.md)) |
| `clean.read_mode` | `strict \| fallback \| robust` | `fallback` |
| `clean.read_source` | `auto \| config_only \| null` | `null` |
| `clean.read` | `CleanRead \| null` | `null` |
| `clean.required_columns` | `list[str]` | `[]` |
| `clean.validate` | `CleanValidate` | `{}` |

`CleanRead`:

| Campo | Tipo | Default |
|---|---|---|
| `source` | `auto \| config_only` | `auto` |
| `delim` | `string \| null` | `null` |
| `header` | `bool` | `true` |
| `encoding` | `string \| "auto" \| null` | `null` |
| `decimal` | `string \| null` | `null` |
| `skip` | `int \| null` | `null` |
| `auto_detect` | `bool \| null` | `null` |
| `all_varchar` | `bool \| null` | `null` |
| `quote` | `string \| null` | `null` |
| `escape` | `string \| null` | `null` |
| `comment` | `string \| null` | `null` |
| `ignore_errors` | `bool \| null` | `null` |
| `allow_rejected_rows` | `bool \| null` | `null` |
| `strict_mode` | `bool \| null` | `null` |
| `null_padding` | `bool \| null` | `null` |
| `parallel` | `bool \| null` | `null` |
| `nullstr` | `string \| list[string] \| null` | `null` |
| `columns` | `dict[string,string] \| null` | `null` |
| `normalize_rows_to_columns` | `bool` | `false` |
| `align_by_header` | `bool` | `false` |
| `trim_whitespace` | `bool` | `true` |
| `sample_size` | `int \| null` | `null` |
| `sheet_name` | `string \| int \| list[string\|int] \| null` | `null` |
| `source_file` | `bool` | `false` |
| `mode` | `explicit \| latest \| largest \| all \| null` | `latest`¹ |
| `glob` | `string` | `*` |
| `prefer_from_raw_run` | `bool` | `true` |
| `allow_ambiguous` | `bool` | `false` |
| `include` | `list[string] \| null` | `null` |

¹ Il default runtime è `latest` (file raw più recente). Se `include` è specificato e `mode` è omesso, il default diventa `explicit`. Precedenza: `explicit` > `include`, `latest` > altrimenti.

Note pratiche:

- **`clean.read.encoding: auto`**: decodifica il CSV riga per riga (`utf-8` → `cp1252` → `iso-8859-1`) e normalizza a UTF-8 prima di DuckDB. Serve ai file con encoding misto (es. Consip): il raw resta intatto, non si perdono righe. Il decode avviene solo su `.csv`/`.tsv`/`.txt`.
- **`clean.read.allow_rejected_rows`**: senza questo opt-out, un clean con `rejected_rows > 0` fa fallire la validazione. Le righe scartate da `ignore_errors` non sono più un warning silenzioso.
- **Macro SQL standard**: il toolkit carica automaticamente 10 macro DuckDB
  (`normalize_string`, `cast_int`, `cast_bigint`, `cast_double`,
  `normalize_italian_number`, `normalize_italian_integer`, `decode_flag`,
  `remove_dot_thousands`, `safe_date`, `pad_code`). Possono essere usate in qualsiasi `clean.sql`
  senza importazioni né configurazioni. Dettaglio: [standard-macros.md](standard-macros.md).
- i file `.xlsx` sono supportati nel layer CLEAN via `engine="openpyxl"`
- i file `.ods` (OpenDocument) sono supportati nel layer CLEAN via `engine="odf"` (odfpy)
- i file `.xls` (Excel 97-2003) sono supportati via `engine="xlrd"`
- RAW conserva il workbook originale senza convertirlo
- per Excel le opzioni principali sono `header`, `skip`, `columns`, `trim_whitespace`, `sheet_name`
- `sheet_name` (stringa, intero o lista): seleziona il foglio da leggere; default = primo foglio (`0`)
  - la stringa è un nome esatto; se non esiste, viene confrontata **case-insensitive**
  - con `*`, `?` o `[...]` è un glob case-insensitive e deve matchare **un solo** foglio
  - una **lista** legge più fogli e li concatena, aggiungendo `__sheet_name` (nome del foglio di origine)
- `mode: all` seleziona più **file** raw, non più fogli: per i fogli si usa `sheet_name` (lista)
- `clean.read` è per dataset, non per source: con più file la stessa selezione vale per tutti
- `source_file: true` e `inject_column` funzionano anche con Excel: espongono `__source_file` e il valore costante per source, come nel path CSV
- `keep_default_na: false` preserva le celle che pandas tratterebbe come null (`NA`, `N/A`, `NaN`, `NULL`): serve ai codici che coincidono con quei valori (es. provincia `NA` = Napoli)

Esempio multi-foglio (es. 4 fogli omogenei di un workbook ministeriale):

```yaml
clean:
  read:
    source: auto
    mode: latest
    header: true
    sheet_name:
      - Tribunali
      - Corti d'Appello
      - Giudici di Pace
      - Tribunale per i Minorenni
```

La colonna `__sheet_name` permette di ricostruire in SQL un campo che nel foglio
manca (es. `COALESCE(tipo_ufficio, __sheet_name)`).
- con `header: false` + `columns` è possibile specificare i nomi-colonna manualmente per file Excel senza intestazione
- `normalize_rows_to_columns: true` ha senso solo insieme a `columns`
- con `normalize_rows_to_columns: true`, il toolkit normalizza le righe corte del CSV allo schema atteso prima di esporre `raw_input`: le celle mancanti diventano **NULL** (non stringa vuota)
- `align_by_header: true` (insieme a `normalize_rows_to_columns: true`) allinea le righe per nome colonna invece che per posizione: colonne attese ma non presenti nell'header vengono riempite con **NULL**; colonne extra nel CSV vengono ignorate; colonne in ordine diverso vengono riallineate. Richiede `header: true`.
- `all_varchar: true` passa `all_varchar=true` a DuckDB: **tutte** le colonne restano `VARCHAR` e lo sniffing non assegna tipi numerici. È la protezione contro la corruzione dei numeri in **formato italiano** (`1.234`, `121.330`): con `source: auto` lo sniffing può tipizzare `DOUBLE` una colonna i cui valori hanno un solo punto, e le macro `normalize_italian_*` la corrompono (×10 / ÷10). Consente anche di leggere per **nome colonna** (l'ordine può cambiare tra anni). Alternativa più esplicita ma più lunga: dichiarare ogni colonna `VARCHAR` in `columns`.
- ⚠️ `all_varchar` e `columns` insieme: **vince `columns`** (i tipi dichiarati definiscono lo schema) e `all_varchar` è ignorato. Il toolkit emette un warning: usa uno dei due, non entrambi.

`CleanValidate`:

| Campo | Tipo | Default |
|---|---|---|
| `primary_key` | `list[str]` | `[]` |
| `not_null` | `list[str]` | `[]` |
| `ranges` | `dict[str, RangeRule]` | `{}` |
| `max_null_pct` | `dict[str, float]` | `{}` |
| `min_rows` | `int \| null` | `null` |
| `infer_not_null` | `bool` | `false` |
| `infer_not_null_exclude` | `list[str]` | `[]` |

`infer_not_null` è opt-in: se `true`, le colonne del RAW complete (0% missing
nel profilo) e non elencate in `infer_not_null_exclude` vengono aggiunte ai
`not_null` del CLEAN. La completezza del RAW non garantisce che il CLEAN resti
non-null (sentinelle azzerate, `TRY_CAST`, `safe_date`, `CASE`): per questo il
default è `false` e le colonne con trasformazioni che producono NULL vanno
dichiarate esplicitamente solo quando serve il controllo.

`RangeRule`:

| Campo | Tipo | Default |
|---|---|---|
| `min` | `float \| null` | `null` |
| `max` | `float \| null` | `null` |

## mart

| Campo | Tipo | Default |
|---|---|---|
| `mart.tables` | `list[MartTable]` | `[]` |
| `mart.required_tables` | `list[str]` | `[]` |
| `mart.validate` | `MartValidate` | `{}` |

`MartTable`:

| Campo | Tipo | Default |
|---|---|---|
| `name` | `string` | nessuno |
| `sql` | `string` | nessuno |
| `years` | `list[int]` | `null` |
| `source_layer` | `string` | `clean` |
| `source_table` | `string \| null` | `null` |
| `row_group_size` | `int \| null` | `null` |
| `internal` | `bool` | `false` |

`internal: true` = tabella intermedia del compose. Viene materializzata in
`out/` (le tabelle successive la leggono nella stessa sessione), ma **non**
entra in `mart_refs`/`marts` del registry: nessun consumer deve leggerla su
GCS. Usala per lo staging condiviso (es. una lettura unica di un support che
altrimenti verrebbe riscaricato da nodi, archi e copertura).

Il flag governa il **contratto**, non il trasporto: un workflow che sincronizza
tutta `out/data/mart/` (es. `gsutil rsync`) carica comunque il parquet. Per non
pubblicarlo serve un sync a lista esplicita, come fa `legal-graph`.

**Compose mart-only e colonne del catalogo.** Un dataset senza `clean` non ha
un parquet da cui derivare lo schema. Il registry usa la **prima tabella mart
non-`internal`** dichiarata in `mart.tables`: è la tabella-card del compose
(`mart_hub`, `mart_legal_nodes`, `mart_partecipate_entities`). Le sue colonne
diventano `datasets[].columns`, con `role`/`semantic_type`; le altre tabelle
restano raggiungibili da `mart_refs`. Conseguenza: lo staging va sempre marcato
`internal: true`, altrimenti diventerebbe la fonte dello schema del dataset.

L'altra forma di compose è `raw.enabled: false` + `clean.sql` (vedi sezione
`raw`): in quel caso il CLEAN è un artefatto vero e il registry ne legge le
colonne, quindi il dataset non è più "mart-only". Le due forme sono alternative;
non esiste un default implicito tra le due.

Un compose **mart-only** può dichiarare `support:` (senza `clean`/`raw`): i support
risolti finiscono in `metadata.inputs` del MART con `support`, `sha256` e
`origin` dove disponibili, così `toolkit inspect provenance` li espone e può
seguirne il clean. Il multi-year mart-only con `support` non è supportato:
`run_mart_multi_year` richiede file clean/mart del dataset compose; per un
compose con support usare `raw.enabled: false` + `clean.sql`.

`MartValidate`:

| Campo | Tipo | Default |
|---|---|---|
| `table_rules` | `dict[str, MartTableRuleConfig]` | `{}` |

`MartTableRuleConfig`:

| Campo | Tipo | Default |
|---|---|---|
| `required_columns` | `list[str]` | `[]` |
| `not_null` | `list[str]` | `[]` |
| `primary_key` | `list[str]` | `[]` |
| `ranges` | `dict[str, RangeRule]` | `{}` |
| `min_rows` | `int \| null` | `null` |

Note pratiche:

- `mart.tables[].row_group_size` decide quante righe per row group nel parquet
  di output (default DuckDB: 122.880). Serve alle tabelle lette **per chiave**
  da file remoti (GCS/HTTP): il row group è l'unità minima che il lettore
  scarica, e con il default una tabella più piccola finisce in un blocco solo.
  Minimo 2048 (STANDARD_VECTOR_SIZE): valori più bassi sono rifiutati, perché
  DuckDB li alzerebbe in silenzio.
- `clean.validate` controlla il parquet CLEAN complessivo del dataset/anno
- `mart.validate.table_rules` controlla invece ogni tabella MART per nome
- le chiavi di `table_rules` devono corrispondere ai `name` dichiarati in `mart.tables`
- se una regola punta a una tabella non dichiarata, il validator la segnala come orphan rule

Esempio minimo corretto:

```yaml
mart:
  tables:
    - name: mart_summary
      sql: sql/mart/mart_summary.sql
  required_tables:
    - mart_summary
  validate:
    table_rules:
      mart_summary:
        min_rows: 1
```

Esempio tipico con piu' vincoli su una tabella:

```yaml
mart:
  tables:
    - name: mart_summary
      sql: sql/mart/mart_summary.sql
  required_tables:
    - mart_summary
  validate:
    table_rules:
      mart_summary:
        required_columns:
          - anno
          - totale
        not_null:
          - anno
          - totale
        primary_key:
          - anno
        ranges:
          totale:
            min: 0
        min_rows: 1
```

Esempio completo con due tabelle:

```yaml
clean:
  validate:
    primary_key:
      - anno
      - comune
    not_null:
      - anno

mart:
  tables:
    - name: mart_summary
      sql: sql/mart/mart_summary.sql
    - name: mart_detail
      sql: sql/mart/mart_detail.sql
  required_tables:
    - mart_summary
    - mart_detail
  validate:
    table_rules:
      mart_summary:
        required_columns:
          - anno
          - totale
        primary_key:
          - anno
        min_rows: 1
      mart_detail:
        required_columns:
          - anno
          - comune
        primary_key:
          - anno
          - comune
```

Errori comuni:

- mettere `required_columns`, `not_null` o `primary_key` direttamente sotto `mart.validate` invece che dentro `table_rules.<nome_tabella>`
- usare come chiave di `table_rules` un nome diverso da quello dichiarato in `mart.tables`
- aspettarsi che `clean.validate` valga automaticamente anche per le tabelle MART

## mart.tables[].years — output multi-anno (sostituisce cross_year)

Invece del modulo `cross_year` rimosso, le tabelle MART possono dichiarare `years` per aggregare dati da più anni:

```yaml
mart:
  tables:
    - name: clean_union
      sql: sql/multi_year/clean_union.sql
      years: [2022, 2023]
      source_layer: clean
```

Campi aggiuntivi su `MartTable` (oltre a `name` e `sql`):

| Campo | Tipo | Default |
|---|---|---|
| `years` | `list[int]` | `None` (usa anno corrente) |
| `source_layer` | `clean \| mart` | `clean` |
| `source_table` | `string \| null` | `null` |

Note:

- quando `years` è specificato, il runner unisce tutti i parquet degli anni indicati e li espone come view `clean_input`
- con `source_layer: mart`, `source_table` è obbligatorio; legge `<year>/<source_table>.parquet` da ogni anno
- gli output vengono scritti in `root/data/mart/<dataset>/<name>.parquet` (livello dataset, senza anno)
- la validazione multi-anno non produce un validation.json separato (la validazione è integrata in MART)

## support

Dataset / codelist / file / external di riferimento per i join nei SQL di clean e mart.
Vengono eseguiti (o riusati) **prima** del candidate; il risultato è esposto
al template SQL come placeholder `{support.NAME.*}` (vedi ADR-005).

| Campo | Tipo | Default |
|---|---|---|
| `support[].name` | `str` | — (obbligatorio, univoco) |
| `support[].type` | `dataset` \| `codelist` \| `file` \| `external` | `dataset` |
| `support[].config` | path dataset.yml | — (solo `dataset`) |
| `support[].years` | `list[int]` | — (solo `dataset`, `external`) |
| `support[].id` | `str` | — (solo `codelist`) |
| `support[].agency` | `str` | `ESTAT` (solo `codelist`) |
| `support[].provider` | `str` | `sdmx` (solo `codelist`) |
| `support[].max_age_days` | `int` | — (solo `codelist`; assente = riusa se esiste) |
| `support[].path` | `str` | — (solo `file`, relativo al root candidate) |
| `support[].command` | `str` | — (solo `file`, opzionale: rigenera il file) |
| `support[].uri` | `str` | — (solo `external`: gs:// o https:// URL) |
| `support[].repo` | `str` | — (solo `external`: repo produttore, es. `"open-politica"`) |
| `support[].slug` | `str` | — (solo `external`: dataset slug) |
| `support[].layer` | `clean` \| `mart` | `clean` (solo `external` con `repo`+`slug`) |
| `support[].path` | `str` | — (solo `external`+`repo`: path nel repo su GitHub raw; solo `file`: path locale) |
| `support[].registry` | `str` | — (solo `external`+`repo`: path esplicito al registry.json) |
| `support[].bucket` | `str` | — (solo `external`: `clean` o `mart`) |
| `support[].pattern` | `str` | — (solo `external`: pattern key da lab-connectors) |
| `support[].prefix` | `str` | `""` (solo `external`: prefisso repo, es. `"eurostat/"`) |
| `support[].table` | `str` | — (solo `external` layer mart: tabella; inferita se unica nel registry) |
| `support[].materialize` | `bool` | `support_cache` (solo `external`) |

**Cache degli external in locale (`materialize`).** Un compose in loop locale
rilegge gli stessi parquet a ogni run. Con `materialize: true` (o il default di
dataset `support_cache: true`) il toolkit scarica l'artefatto **una volta** in
`out/data/support/_external/<hash(URI canonico)>/` (per GCS `gs://bucket/key`,
non l'URL effimero/firmato) e lo riusa finché la fonte non cambia:

- una **HEAD** per oggetto legge i validatori (`ETag`/`Last-Modified`/`Content-Length`);
- se coincidono col sidecar `metadata.json` accanto al file, **zero byte** di dato;
- altrimenti un download, scrittura atomica e sidecar aggiornato;
- `--refresh-support` forza il download, anche sui comandi `run clean`/`run mart`; `smoke`/`--sample-*` non aggiornano la cache.

La chiave è l'URI canonico (`gs://bucket/key` per GCS, l'URL completo per le
altre fonti), non il nome support né l'URL firmato: due compose dello stesso repo
che leggono lo stesso artefatto condividono un file e due URL firmati diversi
dello stesso oggetto riusano la stessa cache. Per gli oggetti versionati la
`generation` resta un campo separato (chiave cache, sidecar, metadata clean):
generazioni diverse dello stesso oggetto non si sovrascrivono e l'oggetto con
`#`/`?` nel nome non collide con la generazione. La cache **non è un layer**: vive fuori
da `clean/` e `mart/`, non entra nel registry e non viene sincronizzata su GCS.
Riusa la decisione del RAW (ADR-007) tramite `toolkit/raw/freshness.py`.

```yaml
support_cache: true            # default per tutti gli external del dataset
support:
  - name: senato_corpus
    type: external
    repo: senato-akn
    slug: senato_corpus
    layer: clean
    years: [2026]
  - name: piccolo
    type: external
    uri: "https://..."
    materialize: false         # override: resta letto da rete
```

Senza validatori HTTP (la HEAD non risponde o non espone `ETag`/`Last-Modified`)
il file si riscarica: la cache non indovina.

**Supporti `external` CLEAN privati (signing).** Gli URL del bucket CLEAN possono
essere firmati V4 tramite `lab-connectors[gcs]`. La firma è **spenta di default** e
si attiva con `DCL_CLEAN_SIGNING=on`; `DCL_GCS_SIGNER` indica la service account
da impersonare (ADC locale o WIF in CI), `DCL_GCS_SIGNED_URL_TTL` il TTL in
secondi. Solo gli URL del bucket CLEAN vengono firmati: MART, GitHub raw e altre
fonti restano invariati. Se il signing è attivo ma il signer manca, il run
fallisce con errore esplicito invece di ripiegare su URL pubblici.

La firma avviene solo al confine di esecuzione (HEAD/download per la cache
`materialize` o SQL passato a DuckDB). SQL renderizzato persistito
(`_run/*_rendered.sql`), metadata, run record, log ed eccezioni ricevono solo
l'URL canonico/pubblico: nessun URL firmato viene scritto negli artefatti. In
caso di 403/404 il messaggio distingue firma scaduta/permessi da oggetto
assente. Per `materialize` la cache key resta l'URI canonico
`gs://bucket/key` (+ `generation`), quindi URL firmati diversi dello stesso
oggetto riusano lo stesso file.

**Placeholder di path nel SQL.** Con `year` esplicito il support espone:
- `{support.NOME.path}`: URL risolto. Con **un solo anno** è il file di
  quell'anno; con più anni resta il template `{year}`, che il render sostituisce
  con l'anno del **run** — possono essere diversi (es. compose 2026 che legge
  ANAC 2023). Per il multi-anno usare `{support.NOME.clean}`, che è una lista
  di URL resa come array DuckDB (`read_parquet({support.NOME.clean})`).
- `{support.NOME.clean}`: lista degli URL risolti, anno per anno.
- `{support.NOME.mart.TABELLA}`: per un support `dataset` multi-anno è il file
  dell'anno del **run** (fallback al primo anno del support se quell'anno non
  è dichiarato); per un `external` con `table` e URI per-anno (`{year}`) è
  l'URL dell'anno del run. Le tabelle con `years` espliciti restano flat:
  stesso file per ogni anno. Un `external` con URI glob non è mappato (un glob
  HTTP non è leggibile per-anno).

```yaml
support:
  - name: comuni
    type: dataset                 # materializza: run del config (skip se clean+mart presenti)
    config: "../../support_datasets/istat-elenco-comuni/dataset.yml"
    years: [2026]
  - name: geo
    type: codelist                # materializza: fetch_codelist → parquet canonico
    agency: ESTAT
    id: GEO
  - name: quartieri
    type: file                    # materializza: exec command se il file manca
    path: "mapping/colonnine-quartieri.csv"
    command: "python mapping/colonnine_quartieri.py"
  # Forma dichiarativa consigliata: il path lo risolve il registry del produttore
  - name: ddl_senato
    type: external
    repo: open-politica
    slug: senato_ddl
    layer: clean
    years: [13, 14, 15, 16, 17, 18, 19]
  - name: emendamenti_per_atto
    type: external
    repo: senato-akn
    slug: senato_emendamenti
    layer: mart
    table: mart_emendamenti_per_atto   # opzionale se unica nel registry
    years: [2026]
  # File GitHub raw non ancora nel registry del produttore
  - name: gu_acts
    type: external
    repo: gu-monitor
    path: data/gu_acts.parquet
  # Forme legacy backward-compat
  - name: pnrr_progetti
    type: external
    uri: "gs://dataciviclab-clean/pnrr_progetti/{year}/pnrr_progetti_{year}_clean.parquet"
    years: [2024, 2025, 2026]
  - name: anac_cross
    type: external
    bucket: clean                 # usa lab_connectors.gcs.gs_url()
    pattern: clean_parquet
    slug: anac_cross
    years: [2026]
```

**Risoluzione `external` (prima vince — `uri` ha priorità backward-compat):**
1. `uri` pieno (gs:// o https://, `{year}` opzionale).
2. `repo`+`path` — `raw.githubusercontent.com/dataciviclab/{repo}/main/{path}`.
3. `repo`+`slug`+`layer` — carica `registry/registry.json` del produttore
   (path esplicito via `registry:`, altrimenti scan workspace, altrimenti
   GitHub `dataciviclab/{repo}`) e costruisce l'URL con `https_url()` +
   `prefix_for_slug()`. Uno slug assente dal registry è un errore di config.
4. `bucket`+`pattern`+`slug` — path canonici lab-connectors.

**Orchestrazione (ensure):** gli output attesi per tipo sono — `dataset`:
parquet clean + tutte le tabelle mart (per anno); `codelist`:
`out/data/support/{name}/{name}.parquet`; `file`: il path dichiarato;
`external`: URI GCS (nessuna materializzazione, il file esiste già).
Se gli output sono già presenti il run li **riusa** (skip-if-exists, per-anno);
la rigenerazione forzata è `toolkit run --refresh-support`. Un support fallito
blocca il candidate. L'esecuzione di un `command` file richiede
`TOOLKIT_ALLOW_SCRIPT_SOURCE=1`.

Per le **codelist** la materializzazione scrive un sidecar
`out/data/support/{name}/metadata.json` con `fetched_at`, `origin`, `codelist_id`
e numero di righe. Con `max_age_days: N` il support viene rifetchato quando il
sidecar supera N giorni (o manca); senza il campo il comportamento resta
“riusa se esiste”. Serve alle classificazioni che cambiano nel tempo (NUTS,
NACE) senza dipendere da `--refresh-support` manuale.

**Placeholder nel SQL** (il toolkit li risolve prima di eseguire):

| Placeholder | Risolve a |
|---|---|
| `{support.NAME.mart}` | prima tabella mart del support (compat) |
| `{support.NAME.mart.TABLE}` | tabella mart specifica |
| `{support.NAME.clean}` | **dataset**: parquet clean (glob locale). **external multi-anno**: lista URL (array SQL DuckDB). **external single-anno**: URL singolo. |
| `{support.NAME.path}` | file materializzato (codelist/file) o URI GCS (external) |
| `{support.NAME.outputs}` | lista completa degli output |

I SQL devono usare i placeholder e non path hardcoded: `check_support_path_drift`
segnala il drift come warning in dry-run.

## validation

Campi supportati:

| Campo | Tipo | Default |
|---|---|---|
| `validation.fail_on_error` | `bool` | `true` |

## config

Il blocco `config:` non è più letto dal toolkit: il vecchio `config.strict` è
stato rimosso insieme a `--strict-config`. Un `config:` residuo viene ignorato
senza effetto (nessun warning, nessun errore).

## output

Campi supportati:

| Campo | Tipo | Default |
|---|---|---|
| `output.artifacts` | `str` | `standard` (accettato ma ignorato) |
| `output.legacy_aliases` | — | rimosso, non ha più effetto |

## duckdb

Configurazione del motore DuckDB per il dataset (opzionale). Il valore viene
passato a `safe_connect` nel layer clean. Gerarchia: default lab `2GB` →
`duckdb.memory_limit` (per-dataset) → env `DUCKDB_MEMORY_LIMIT` (per ambiente).

| Campo | Tipo | Default |
|---|---|---|
| `duckdb.memory_limit` | `string` | `None` (default lab `2GB`) |

Esempio — dataset con join pesanti nel clean (OOM con il default):

```yaml
duckdb:
    memory_limit: "4GB"
```

## Legacy rimosso

Le forme seguenti non sono piu supportate. Non generano warning legacy: falliscono subito con errore di config e va usata la shape canonica.

| Legacy rimosso | Usa invece |
|---|---|
| `raw.source` | `raw.sources` |
| `raw.sources[].plugin` | `raw.sources[].type` |
| `raw.sources[].id` | `raw.sources[].name` |
| `clean.read: "auto"` | `clean.read.source: auto` |
| `clean.read.csv.*` | `clean.read.*` |
| `clean.sql_path` | `clean.sql` |
| `mart.sql_dir` | `mart.tables[].sql` |
| `bq` | rimuovere il campo |

## Esempi minimi

### RAW only

```yaml
dataset:
  name: raw_demo
  years: [2024]

raw:
  sources:
    - name: local_csv
      type: local_file
      args:
        path: data/input.csv
        filename: input_{year}.csv
```

### CLEAN only

Presuppone che il layer RAW esista gia sotto `root/data/raw/...`.

```yaml
dataset:
  name: clean_demo
  years: [2024]

clean:
  sql: sql/clean.sql
  read:
    mode: explicit
    include: raw_*.csv
    delim: ";"
```

### MART

Presuppone che il layer CLEAN esista gia sotto `root/data/clean/...`.

```yaml
dataset:
  name: mart_demo
  years: [2024]

mart:
  tables:
    - name: mart_summary
      sql: sql/mart/mart_summary.sql
  required_tables: mart_summary
  validate:
    table_rules:
      mart_summary:
        min_rows: 1
```

### Multi-year MART

Presuppone che i layer annuali richiesti esistano già sotto `root/data/clean/...` oppure `root/data/mart/...`.

```yaml
dataset:
  name: mart_multi_demo
  years: [2022, 2023]

mart:
  tables:
    - name: clean_union
      sql: sql/multi_year/clean_union.sql
      years: [2022, 2023]
      source_layer: clean
```

## Errori config: come leggerli

`toolkit validate`, `preflight`, batch e run condividono un unico **ConfigReport**:

```json
{
  "ok": false,
  "slug": "nome_canonico",
  "schema_version": 1,
  "config_path": "/path/dataset.yml",
  "errors": [
    {"code": "schema.support_field_missing", "message": "support[0].name mancante o vuoto", "field": "support[0].name"}
  ],
  "warnings": [
    {"code": "semantic.tags_missing", "message": "'dataset.tags' non impostato (standard candidate: lista kebab-case descrittiva)", "field": "dataset.tags"}
  ]
}
```

- `slug` è sempre `dataset.name` per le config valide; `config_path` è il file risolto.
- Ogni voce di `errors`/`warnings` è un oggetto `{code, message, field}` (non una stringa).
- I namespace dei codici sono `parse.*`, `schema.*`, `semantic.*`, `plan.*`.
- `load_config`, `validate_config`, preflight e run usano lo stesso parse e la stessa validità: un config invalido non viene eseguito.
- I warning sono mostrati in output umano e in `config_warnings` nei report batch; gli errori bloccano l'esecuzione (`config_ok=false`, exit 1).
