# Runtime e modalità

Il kernel `toolkit.runtime` compone tutte le modalità di esecuzione; CLI, API
Python e batch sono adapter sottili che risolvono i parametri e presentano il
risultato.

| Modalità | Entry point | Fasi | Prerequisiti step | Esito |
|---|---|---|---|---|
| Full | `toolkit run -c ...` | config check → preflight → support → anni → multi-year → readiness | non applicabili (RAW/CLEAN prodotti nel run) | `passed`/`failed`, `PipelineRun` + `YearRun` |
| Step | `toolkit run raw\|clean\|mart`, `cmd_run.run(step=...)` | config check → piano → layer richiesti → multi-year per `mart` | `clean`/`mart` fail-closed su RAW/CLEAN, integrità, legacy, stale, support | stesso risultato strutturato, exit 0/1 |
| Batch | `toolkit run --batch FILE [--step ...]` | invoca il kernel Full/Step per config | quelli della modalità invocata | report aggregato, un `PipelineRun` per config |
| Dry-run | `--dry-run` | config check → piano → validazione SQL, nessun layer/output | stessi esiti della modalità, nessun output | `DRY_RUN` se i controlli passano |
| Preflight | `toolkit run preflight` | servizio `domain.preflight` | config/fonti/SQL secondo flag | report preflight, nessun run record |

## Prerequisiti fail-closed

Prima di `run clean` / `run mart`:

- **clean**: RAW corrente presente e verificato (`valid`), validazione non
  fallita, `config_hash` coerente con la configurazione corrente; support
  dichiarati risolti.
- **mart**: tutte le CLEAN richieste (anni selezionati e `mart.tables[].years`)
  presenti, verificate, non stale, con validazione superata; support risolti.
- `incoherent`, `missing_metadata`, `legacy_unverified` e `stale` bloccano senza
  eseguire layer né creare staging. `--allow-legacy` è l'unico opt-in esplicito
  ed è tracciato in `results.prerequisites.waived` e nello stage `prerequisite`.
- In caso di errore il `PipelineRun` è `FAILED` con stage `prerequisite`.

## Errori CLI

I comandi sono decorati con `cli_guard` (`toolkit.cli.common`): errori attesi
→ `error: ...` su stderr, oppure JSON `{"error", "error_type"}` con `--json`;
`typer.BadParameter` resta exit 2; nessun traceback grezzo.
