# ADR-007: Fingerprint della fonte RAW — niente rifetch a byte identici

**Status:** implemented (2026-12) — PR #573 (commit `fa4d39c`)

## Contesto

Il modello RAW del toolkit è *fetch-all → riscrivi*. Ogni run scarica tutte le
fonti anche quando la fonte non è cambiata, e con `output_policy: versioned`
scrive una copia nuova (`file_1.csv`, `file_2.csv`, …) anche quando i byte sono
identici a quelli del run precedente.

Misure sui run record del workspace (13.212 record, layer `raw` = 71% del tempo
dei layer, `clean` 20%, `mart` 10%): il raw ≥ 60 s nel 3,1% dei run (407/13.212),
ma quei run dominano il totale. Per tipo fonte il tempo raw è: `script` 44%,
`http_file` 19%, `sdmx` 15%, `ckan` 6%, `sparql` 6%, `dbnomics` 1%,
`local_file` 2%.

Il toolkit già calcola lo `sha256` di payload e file scritti
(`raw/run.py`) ma non lo confronta mai con il run precedente: l'impronta
esiste, manca la decisione. `raw.sources[].incremental` (ADR-006) copre le
fonti stream, non gli snapshot che non cambiano.

Alternative considerate:

- **Riscrivere tutto e deduplicare a valle** (clean): non risparmia banda né
  tempo raw, e il raw versionato continua a crescere.
- **Conditional GET (`If-None-Match` → 304)**: semanticamente il massimo, ma
  richiede di far passare gli header attraverso i fetch adapter
  (`fetch_payload` oggi torna `(bytes, origin)`), cioè un cambio di contratto
  su 8 adapter e sui loro test. Rimandato.
- **Persistenza del raw nel data plane**: risolve la disponibilità su runner
  effimero, non la decisione. È un'altra feature.

## Decisione

1. **Il fingerprint è per-source e vive nel metadata del layer raw**, sotto
   `fingerprints.<name>`: `status` (`fetched`/`unchanged`), `basis`
   (`probe`/`content`), `content_sha256`, `files[]`, `probe`, `source_hash`.
   Nessun artifact nuovo: è il `metadata.json` che il layer scriveva già.
2. **Riuso post-fetch sempre attivo**: se il payload scaricato è identico a
   quello del run precedente e i file di quel run esistono, non si riscrive.
   Con `versioned` smette la duplicazione; `basis: content`.
3. **Skip del download opt-in** (`raw.sources[].freshness: probe`): validatori
   HTTP (`ETag`, `Last-Modified`, `Content-Length`) letti con una HEAD prima
   del fetch. Solo per i tipi con una HEAD interrogabile: oggi `http_file`,
   dichiarato nel catalogo `core/source_types.py` (`probe=True`), non in una
   lista duplicata. Su un tipo senza validatori la config è rifiutata al load:
   un'opzione inerte in silenzio è peggio di un errore.
4. **Senza validatori non si indovina**: nessun `ETag`, nessun `Last-Modified`
   → download. `Last-Modified` da solo è accettato (semantica
   `If-Modified-Since`) con il limite di granularità di un secondo.
5. **Lo stato è legato alla config della fonte, non al `dataset.yml`
   intero**: il fingerprint include un `source_hash` calcolato su tipo, args
   risolti (`{year}`), extractor effettivo, client e `output_policy`. Cambiare
   `clean.sql` o aggiungere una tabella mart non invalida il raw; abilitare
   `freshness` non cambia il file e non deve produrne una copia nuova.
6. **Anche il profilo si riusa** quando il file primario è quello riusato e il
   `dataset.yml` è identico. Il profilo è deterministico da file +
   `clean.read`/`read_mode`: rigenerarlo era il costo dominante di una run
   senza download (misurato su `farmacie`: 2,5 s su 3,1 s). Guardie: profilo
   precedente `ok`, stessa `toolkit_version`, stesso `config_hash` del dataset,
   `_profile/raw_profile.json` presente.
7. **Fuori scope**: fonti `incremental` (il payload è un delta, non lo
   snapshot) e run campionate (`--sample-bytes`).

## Conseguenze

**Positive:**

- il run identico non consuma banda (con `probe`) e non duplica il raw;
- la metrica del risparmio è nel run record (`metrics.reused_sources`:
  sorgente + `basis`), quindi si può misurare prima di decidere altro;
- nessun artifact nuovo, nessun bucket nuovo: il contratto è il `metadata.json`
  di layer che esiste già, e il campo `freshness` è opzionale.

**Misure (dataset reale `farmacie`, CSV 11,1 MB, ETag, `overwrite`):**

| run | layer raw |
|---|---|
| cold (fetch + scrittura + profilo) | 5,19 s |
| fingerprint probe, senza riuso profilo | 3,12 s (mediana) |
| fingerprint probe + profilo riusato | **0,52 s** (n=8, 0,46-0,59) |

Il residuo è la HEAD (~0,33 s) più l'overhead del run. `clean` eseguito dopo il
riuso del profilo: `ok=True`, 59.309 righe, 22 colonne.

**Negative:**

- su runner effimero il raw non c'è: il fingerprint è un no-op finché il raw
  non vive nel data plane. È la stessa condizione della baseline di ADR-006;
- il confronto `Last-Modified` + `Content-Length` è euristico: per questo
  l'`ETag` vince quando c'è, e senza validatori si scarica;
- una HEAD in più per ogni fonte con `freshness: probe`, e le fonti con header
  di auth custom non sono coperte (la probe non li invia → si scarica).

## Implementazione

- `toolkit/core/source_types.py` — capacità `probe` nel catalogo dei tipi
  fonte (fonte unica: runtime e contratto AI non possono divergere)
- `toolkit/core/config.py` — `raw.sources[].freshness` + validazione al load
- `toolkit/raw/freshness.py` — probe, confronto validatori, riuso file
- `toolkit/raw/run.py` — decisione prima del fetch (probe) e dopo (byte
  identici), `source_hash` della fonte, riuso del profilo con guardie, scrittura
  di `fingerprints` e `profile.reused` nel metadata
- `toolkit/core/run_context.py` — `metrics.reused_sources`
- `lab-connectors` — `probe_url_headers` espone `etag` e `last_modified`
- `tests/test_raw_freshness.py` — confronto validatori, config fail-fast,
  riuso end-to-end (probe, byte identici, file mancante, probe fallita,
  config cambiata, sampling)

## Stato

**implemented (2026-12)** — mergiato in `main` con PR #573 (commit `fa4d39c`):
`toolkit/raw/freshness.py` + `tests/test_raw_freshness.py` (34 test verdi al
2026-12-02). Verificato su due dataset reali (`farmacie` CSV 11 MB,
`popolazione_istat_comunale_2019_2025` ZIP→CSV 47 MB).

Aperto, fuori da questa decisione: validatori per `sdmx`/`ckan` e la
persistenza del raw nel data plane — senza quest'ultima lo skip è un no-op su
runner effimero.
