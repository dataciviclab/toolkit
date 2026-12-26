"""toolkit profile — interfaccia sottile al profiler tabellare.

Nessuna logica di calcolo qui: parsing opzioni, chiamata a ``profile_layer_timed``
e formattazione. Scrive su file solo con ``--out``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Literal, cast

import typer

from toolkit.core.publication import PublicationIntegrityError


def _split_columns(value: str | None) -> tuple[str, ...] | None:
    if value is None:
        return None
    items = tuple(part.strip() for part in value.split(",") if part.strip())
    return items or None


def _fmt_number(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, float):
        return f"{value:.6g}"
    return str(value)


def _fmt_pct(value: Any) -> str:
    if value is None:
        return "n/d"
    return f"{value:.2f}%"


def _column_extra(col: dict[str, Any]) -> str:
    parts: list[str] = []
    numeric = col.get("numeric")
    if isinstance(numeric, dict):
        parts.append(
            "min={} max={} mean={}".format(
                _fmt_number(numeric.get("min")),
                _fmt_number(numeric.get("max")),
                _fmt_number(numeric.get("mean")),
            )
        )
        if numeric.get("median") is not None:
            parts.append(f"median={_fmt_number(numeric.get('median'))}")
    temporal = col.get("temporal")
    if isinstance(temporal, dict):
        parts.append(
            "temporal={}..{}".format(
                _fmt_number(temporal.get("min")), _fmt_number(temporal.get("max"))
            )
        )
    categorical = col.get("categorical")
    if isinstance(categorical, dict):
        top = categorical.get("top_values") or []
        if top:
            values = ", ".join(
                f"{item.get('value')}={item.get('n')} ({_fmt_pct(item.get('pct'))})"
                for item in top[:3]
            )
            suffix = "..." if categorical.get("truncated") or len(top) > 3 else ""
            parts.append(f"top: {values}{suffix}")
    return " · ".join(parts)


def _print_human(payload: dict[str, Any], timings: dict[str, float]) -> None:
    structure = payload.get("structure") or {}
    groups = payload.get("column_groups") or {}
    columns = payload.get("columns") or {}
    source = payload.get("source") or {}
    header = (
        f"Profile: {payload.get('dataset')} · {payload.get('layer')} · year={payload.get('year')}"
    )
    if payload.get("table"):
        header += f" · table={payload.get('table')}"
    typer.echo(header)
    typer.echo(f"Source: {json.dumps(source, ensure_ascii=False, sort_keys=True)}")
    typer.echo(
        f"Structure: {structure.get('row_count')} righe · {structure.get('column_count')} colonne"
    )
    role_text = ", ".join(f"{role}={len(groups.get(role) or [])}" for role in groups)
    typer.echo(f"Roles: {role_text}")
    duplicates = payload.get("duplicates") or {}
    rows_dup = duplicates.get("rows") or {}
    keys = duplicates.get("keys") or []
    key_text = (
        ", ".join(
            f"{k.get('columns')}: unique={k.get('unique')} groups={k.get('duplicate_groups')}"
            for k in keys
        )
        or "nessuna chiave esplicita"
    )
    typer.echo(
        "Duplicates: keys=["
        + key_text
        + f"] rows(excess={rows_dup.get('excess_rows')}, skipped={rows_dup.get('skipped')})"
    )

    typer.echo(f"Columns ({len(columns)}):")
    for name in sorted(columns):
        col = columns[name]
        cardinality = col.get("cardinality") or {}
        completeness = col.get("completeness") or {}
        distinct = cardinality.get("n_distinct")
        mode = cardinality.get("mode")
        unique = cardinality.get("unique")
        if unique is None:
            skipped = col.get("skipped") or {}
            unique_text = (
                "n/d(approx)" if skipped.get("cardinality.unique") == "approx_distinct" else "n/d"
            )
        else:
            unique_text = "sì" if unique else "no"
        line = (
            f"  {name:<24} {str(col.get('duckdb_type') or ''):<12} "
            f"{str(col.get('role') or ''):<11} "
            f"null={_fmt_pct(completeness.get('null_pct')):<8} "
            f"distinct={str(distinct):<6}({str(mode):<6}) "
            f"unique={unique_text:<12}"
        )
        extra = _column_extra(col)
        if extra:
            line += f" | {extra}"
        typer.echo(line)

    for note in payload.get("notes") or []:
        typer.echo(f"Note: {note}")
    typer.echo(
        "Timings: preparazione={:.3f}s · profilo={:.3f}s · totale={:.3f}s".format(
            timings.get("prepare_seconds", 0.0),
            timings.get("profile_seconds", 0.0),
            timings.get("total_seconds", 0.0),
        )
    )


def profile_config(
    config: str | None = typer.Option(
        None, "--config", "-c", help="Path o slug a dataset.yml (default: dataset.yml in CWD)"
    ),
    layer: str = typer.Option("clean", "--layer", "-l", help="Layer: raw, clean, mart"),
    year: int | None = typer.Option(None, "--year", "-y", help="Anno (default: latest)"),
    table: str | None = typer.Option(
        None, "--table", help="Tabella MART (obbligatoria se più tabelle)"
    ),
    depth: str = typer.Option("standard", "--depth", help="Profondità: standard, deep"),
    columns: str | None = typer.Option(
        None, "--columns", help="Colonne separate da virgola (selezione generale)"
    ),
    deep_columns: str | None = typer.Option(
        None, "--deep-columns", help="Colonne separate da virgola per statistiche deep"
    ),
    include_duplicates: bool = typer.Option(
        False,
        "--include-duplicates",
        help="Con depth=deep: calcola duplicati di riga (entro il limite esplicito)",
    ),
    out: str | None = typer.Option(
        None, "--out", help="Scrive il JSON su questo file (unica modalità con scrittura)"
    ),
    json_output: bool = typer.Option(False, "--json", help="Output JSON su stdout"),
) -> None:
    """Profila un layer del dataset (RAW, CLEAN o MART).

    Esempi:
        toolkit profile config -c anzianita --layer clean
        toolkit profile config -c anzianita --layer mart --table mart_sintesi
        toolkit profile config -c pnrr_progetti --layer raw --json
    """
    from toolkit.cli.common import echo_json
    from toolkit.core.discovery import resolve_config_path
    from toolkit.core.io import write_json_atomic
    from toolkit.core.layer_profile import ProfileOptions
    from toolkit.domain.profiling import profile_layer_timed

    try:
        if config is None:
            cfg_path: str = str(resolve_config_path(hint=None))
        else:
            cfg_path = config
        depth_value = str(depth).strip().lower()
        if depth_value not in {"standard", "deep"}:
            raise ValueError("depth deve essere 'standard' o 'deep'")
        options = ProfileOptions(
            depth=cast(Literal["standard", "deep"], depth_value),
            columns=_split_columns(columns),
            deep_columns=_split_columns(deep_columns),
            include_duplicates=include_duplicates,
        )
        profile, timings = profile_layer_timed(
            cfg_path,
            layer,
            year=year,
            table=table,
            options=options,
        )
    except (FileNotFoundError, TypeError, ValueError, PublicationIntegrityError) as exc:
        if json_output:
            echo_json({"error": str(exc)})
        else:
            typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(code=1)

    payload = profile.to_dict()
    payload["timings"] = timings

    if out:
        out_path = Path(out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        write_json_atomic(out_path, payload)

    if json_output:
        echo_json(payload)
        return

    _print_human(payload, timings)
    if out:
        typer.echo(f"Scritto: {Path(out)}")


def register(app: typer.Typer) -> None:
    profile_app = typer.Typer(
        no_args_is_help=True,
        help="Profila i dati di un layer (RAW/CLEAN/MART) senza scrivere query.",
    )
    profile_app.command("config")(profile_config)
    app.add_typer(profile_app, name="profile")
