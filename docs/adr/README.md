# Architecture Decision Records

Decisioni architetturali del toolkit, in ordine cronologico.

La **fonte di verità dello stato è l'`## Stato` di ogni ADR**; questa tabella lo riporta. Uno stato `proposed` su codice già in `main` è un difetto da correggere, non un dettaglio.

| ADR | Titolo | Data | Stato |
|---|---|---|---|
| [001](001-duckdb-engine.md) | DuckDB come motore di trasformazione | 2026-02 | implemented |
| [002](002-three-layers.md) | Tre layer RAW → CLEAN → MART | 2026-02 | implemented |
| [003](003-pydantic-config.md) | Config Pydantic con migrazione graduale | 2026-04 | superseded (2026-07-30) |
| [004](004-parquet-output.md) | Parquet come formato di output | 2026-02 | implemented |
| [005](005-support-ensure.md) | Support dataset unificati — tipo, materializzazione, orchestrazione ensure | 2026-08 | accepted — implementazione in `core/support.py` da riconciliare |
| [006](006-incremental-stream-sources.md) | Ingestione incrementale delle fonti stream — stato nel data plane | 2026-11 | implemented — fase 1 (append-only); fase 2 aperta |
| [007](007-raw-source-fingerprint.md) | Fingerprint della fonte RAW — niente rifetch a byte identici | 2026-12 | implemented |
