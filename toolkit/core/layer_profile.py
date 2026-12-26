from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, Sequence

import duckdb
from lab_connectors.duckdb import gcs_connect, safe_connect
from lab_connectors.gcs.paths import public_url

from toolkit.core._duckdb_gcs import parquet_connect
from toolkit.core.duckdb_config import duckdb_config_for_limit
from toolkit.core.publication import assert_published_file
from toolkit.core.sql_utils import q_ident, sql_literal, sql_path

PROFILE_SCHEMA_VERSION = 1

VALID_ROLES = ("dimension", "metric", "date", "identifier", "geography", "unknown")

# Soglie dichiarate: non sono garanzie di costo, solo limiti espliciti.
_EXACT_DISTINCT_ROW_LIMIT = 100_000
_PROFILE_BATCH_SIZE = 40


def _normalize_key(name: str) -> str:
    """Normalizza un nome colonna per confronto cross-layer.

    APPLICA:
      - .upper() per case-insensitive
      - sostituisce [^A-Z0-9] con underscore
      - comprime underscore multipli

    Copre i casi:
      'Tipo ufficio' → 'TIPO_UFFICIO'
      'Definiti - totale' → 'DEFINITI_TOTALE'
      'ANNOCORSO' → 'ANNOCORSO'
      'Raccolta differenziata (%)' → 'RACCOLTA_DIFFERENZIATA_'
    """
    s = re.sub(r"[^A-Z0-9]+", "_", name.upper())
    return re.sub(r"_+", "_", s).strip("_")


def _describe_columns(con: duckdb.DuckDBPyConnection, relation_name: str) -> list[dict[str, str]]:
    q_relation = q_ident(relation_name)
    described = con.execute(f"DESCRIBE {q_relation}").fetchall()
    return [{"name": str(row[0]), "type": str(row[1])} for row in described]


def profile_relation(con: duckdb.DuckDBPyConnection, relation_name: str) -> dict[str, Any]:
    q_relation = q_ident(relation_name)
    row_count = int(con.execute(f"SELECT COUNT(*) FROM {q_relation}").fetchone()[0])
    columns = _describe_columns(con, relation_name)
    return {
        "row_count": row_count,
        "columns": columns,
    }


def profile_parquet_files(
    files: list[Path],
    *,
    memory_limit: str | None = None,
) -> dict[str, Any]:
    if not files:
        raise ValueError("Cannot profile empty parquet file list")
    for path in files:
        assert_published_file(path)

    with safe_connect(config=duckdb_config_for_limit(memory_limit)) as con:
        if len(files) == 1:
            con.execute(
                f"CREATE VIEW profiled_input AS SELECT * FROM read_parquet('{sql_path(files[0])}')"
            )
        else:
            paths = ",".join(f"'{sql_path(p)}'" for p in files)
            con.execute(f"CREATE VIEW profiled_input AS SELECT * FROM read_parquet([{paths}])")
        return profile_relation(con, "profiled_input")


def compare_layer_profiles(
    source: dict[str, Any] | None,
    target: dict[str, Any] | None,
    *,
    source_layer: str,
    target_layer: str,
    target_name: str | None = None,
) -> dict[str, Any] | None:
    if source is None or target is None:
        return None

    source_columns = {item["name"]: item["type"] for item in source.get("columns", [])}
    target_columns = {item["name"]: item["type"] for item in target.get("columns", [])}

    # Build normalised-key views for case+separator-insensitive comparison.
    # Handles renames like 'Tipo ufficio' → 'tipo_ufficio', 'Definiti - totale' → 'definiti_totale',
    # 'Raccolta differenziata (%)' → 'raccolta_differenziata'.
    source_norm_to_orig = {_normalize_key(name): name for name in source_columns}
    target_norm_to_orig = {_normalize_key(name): name for name in target_columns}

    source_norm = set(source_norm_to_orig.keys())
    target_norm = set(target_norm_to_orig.keys())

    # Columns present in both (normalised match).
    # Use target's casing as the canonical name.
    shared_norm = sorted(source_norm & target_norm)

    # Added: in target but not in source (normalised).
    # Map back to original target casing.
    added_norm = sorted(target_norm - source_norm)
    added_columns = [target_norm_to_orig[u] for u in added_norm]

    # Removed: in source but not in target (normalised).
    # Map back to original source casing.
    removed_norm = sorted(source_norm - target_norm)
    removed_columns = [source_norm_to_orig[u] for u in removed_norm]

    type_changes = []
    for name_norm in shared_norm:
        src_name = source_norm_to_orig[name_norm]
        tgt_name = target_norm_to_orig[name_norm]
        if source_columns[src_name] != target_columns[tgt_name]:
            type_changes.append(
                {
                    "column": tgt_name,  # use target's casing as canonical
                    "from": source_columns[src_name],
                    "to": target_columns[tgt_name],
                }
            )

    payload = {
        "from": source_layer,
        "to": target_layer,
        "source_row_count": source.get("row_count"),
        "target_row_count": target.get("row_count"),
        "row_count_delta": (target.get("row_count") or 0) - (source.get("row_count") or 0),
        "added_columns": added_columns,
        "removed_columns": removed_columns,
        "type_changes": type_changes,
    }
    if target_name is not None:
        payload["target_name"] = target_name
    return payload


# ---------------------------------------------------------------------------
# Universal table profiling — contratto versionato + engine DuckDB
# ---------------------------------------------------------------------------

_ROLE_ORDER = ("dimension", "metric", "date", "identifier", "geography", "unknown")

_SEMANTIC_GEOGRAPHY = {
    "municipality_code",
    "cadastral_code",
    "municipality_name",
    "province_code",
    "region_code",
    "nuts_code",
    "country_code",
}
_SEMANTIC_TEMPORAL = {"year", "month", "quarter"}
_SEMANTIC_METRIC = {"target_value"}
_SEMANTIC_IDENTIFIER = {
    "fiscal_code",
    "ipa_code",
    "cig_code",
    "cup_code",
    "ausa_code",
    "cpv_code",
    "school_code",
    "siope_code",
    "miur_code",
    "ssn_code",
    "sogei_code",
    "ateco_code",
    "person_id",
    "senator_id",
    "ddl_id",
    "ricorso_number",
    "programma_code",
    "fondo_code",
    "indicatore_code",
    "policy_code",
    "obiettivo_code",
}

_ID_NAME_TOKENS = {
    "id",
    "codice",
    "codi",
    "cod",
    "cf",
    "piva",
    "p_iva",
    "fiscal",
    "isin",
    "uuid",
    "matricola",
}

_NUMERIC_TYPE_PREFIXES = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "UHUGEINT",
    "FLOAT",
    "DOUBLE",
    "REAL",
    "DECIMAL",
    "NUMERIC",
)
_STRING_TYPE_BASES = {"VARCHAR", "CHAR", "TEXT", "STRING", "ENUM"}


@dataclass(frozen=True)
class ProfileOptions:
    """Opzioni del profiler: standard economico, deep esplicito e selettivo."""

    depth: Literal["standard", "deep"] = "standard"
    top_n: int = 20
    columns: tuple[str, ...] | None = None
    deep_columns: tuple[str, ...] | None = None
    exact_distinct: bool | None = None
    include_duplicates: bool = False
    duplicate_row_limit: int = 200_000
    quantiles: tuple[float, ...] = (0.25, 0.5, 0.75)
    categorical_cardinality_limit: int = 200
    primary_keys: tuple[tuple[str, ...], ...] = ()

    def __post_init__(self) -> None:
        depth = str(self.depth).strip().lower()
        if depth not in {"standard", "deep"}:
            raise ValueError("ProfileOptions.depth deve essere 'standard' o 'deep'")
        if int(self.top_n) < 1:
            raise ValueError("ProfileOptions.top_n deve essere >= 1")
        if int(self.duplicate_row_limit) < 0:
            raise ValueError("ProfileOptions.duplicate_row_limit deve essere >= 0")
        if int(self.categorical_cardinality_limit) < 0:
            raise ValueError("ProfileOptions.categorical_cardinality_limit deve essere >= 0")
        quantiles = tuple(sorted({float(q) for q in self.quantiles}))
        if any(q < 0.0 or q > 1.0 for q in quantiles):
            raise ValueError("ProfileOptions.quantiles deve contenere valori tra 0 e 1")

        def _norm_columns(value: Sequence[str] | None) -> tuple[str, ...] | None:
            if value is None:
                return None
            return tuple(dict.fromkeys(str(name) for name in value if str(name)))

        primary_keys: list[tuple[str, ...]] = []
        for key in self.primary_keys or ():
            cols = tuple(str(c) for c in key if str(c))
            if cols and cols not in primary_keys:
                primary_keys.append(cols)

        object.__setattr__(self, "depth", depth)
        object.__setattr__(self, "top_n", int(self.top_n))
        object.__setattr__(self, "columns", _norm_columns(self.columns))
        object.__setattr__(self, "deep_columns", _norm_columns(self.deep_columns))
        object.__setattr__(self, "include_duplicates", bool(self.include_duplicates))
        object.__setattr__(self, "duplicate_row_limit", int(self.duplicate_row_limit))
        object.__setattr__(self, "quantiles", quantiles)
        object.__setattr__(
            self, "categorical_cardinality_limit", int(self.categorical_cardinality_limit)
        )
        object.__setattr__(self, "primary_keys", tuple(primary_keys))

    def to_dict(self) -> dict[str, Any]:
        return {
            "categorical_cardinality_limit": self.categorical_cardinality_limit,
            "columns": list(self.columns) if self.columns is not None else None,
            "deep_columns": list(self.deep_columns) if self.deep_columns is not None else None,
            "depth": self.depth,
            "duplicate_row_limit": self.duplicate_row_limit,
            "exact_distinct": self.exact_distinct,
            "include_duplicates": self.include_duplicates,
            "primary_keys": [list(key) for key in self.primary_keys],
            "quantiles": list(self.quantiles),
            "top_n": self.top_n,
        }


@dataclass(frozen=True)
class ColumnSpec:
    """Descrizione di una colonna fornita dall'adapter/config."""

    name: str
    duckdb_type: str
    role: str | None = None
    semantic_type: str | None = None
    is_primary_key: bool = False


@dataclass(frozen=True)
class TableProfile:
    """Risultato strutturato e versionabile del profiler."""

    profile_schema_version: int
    layer: str
    dataset: str | None
    year: int | None
    table: str | None
    source: dict[str, Any]
    options: dict[str, Any]
    structure: dict[str, Any]
    columns: dict[str, dict[str, Any]]
    column_groups: dict[str, list[str]]
    duplicates: dict[str, Any]
    notes: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "column_groups": {role: list(self.column_groups.get(role, [])) for role in _ROLE_ORDER},
            "columns": {name: self.columns[name] for name in sorted(self.columns)},
            "dataset": self.dataset,
            "duplicates": self.duplicates,
            "layer": self.layer,
            "notes": list(self.notes),
            "options": self.options,
            "profile_schema_version": self.profile_schema_version,
            "source": self.source,
            "structure": self.structure,
            "table": self.table,
            "toolkit_schema": "table_profile",
            "year": self.year,
        }

    def to_json(self) -> str:
        return json.dumps(
            self.to_dict(),
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )


_CONTAINER_TYPE_BASES = {"LIST", "STRUCT", "MAP", "UNION", "ARRAY"}


def _base_type(duckdb_type: str) -> str:
    return str(duckdb_type).strip().upper().split("(", 1)[0].strip()


def _is_container_type(duckdb_type: str) -> bool:
    raw = str(duckdb_type).strip().upper()
    if not raw:
        return False
    if raw.endswith("]"):
        return True
    base = _base_type(raw)
    return base in _CONTAINER_TYPE_BASES or base.endswith("[]")


def _is_numeric_type(duckdb_type: str) -> bool:
    if _is_container_type(duckdb_type):
        return False
    base = _base_type(duckdb_type)
    return base.startswith(_NUMERIC_TYPE_PREFIXES)


def _is_string_type(duckdb_type: str) -> bool:
    if _is_container_type(duckdb_type):
        return False
    base = _base_type(duckdb_type)
    return base in _STRING_TYPE_BASES or base.startswith("VARCHAR")


def _is_temporal_type(duckdb_type: str) -> bool:
    if _is_container_type(duckdb_type):
        return False
    base = _base_type(duckdb_type)
    return base in {"DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ"} or base.startswith("TIMESTAMP")


def _normalize_name(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(name).strip().lower()).strip("_")


def _name_suggests_identifier(name: str) -> bool:
    normalized = _normalize_name(name)
    if not normalized:
        return False
    tokens = normalized.split("_")
    return any(token in _ID_NAME_TOKENS for token in tokens)


def _semantic_role(semantic_type: str | None) -> str | None:
    if not semantic_type:
        return None
    st = str(semantic_type).strip().lower()
    if st in _SEMANTIC_TEMPORAL:
        return "date"
    if st in _SEMANTIC_GEOGRAPHY:
        return "geography"
    if st in _SEMANTIC_METRIC:
        return "metric"
    if st in _SEMANTIC_IDENTIFIER:
        return "identifier"
    return None


def classify_column_role(
    name: str,
    duckdb_type: str,
    *,
    role: str | None = None,
    semantic_type: str | None = None,
    is_primary_key: bool = False,
) -> dict[str, str | None]:
    """Classifica il ruolo in modo prudente; i nomi solo suggeriscono.

    Precedenza: ruolo esplicito → semantic_type riconosciuto → tipo data/ora
    → primary_key esplicita → euristica nome (solo ``role_suggestion``) → tipo.
    ``geography`` richiede ruolo esplicito o semantic_type riconosciuto.
    """
    if role is not None:
        explicit = str(role).strip().lower()
        if explicit not in VALID_ROLES:
            raise ValueError(
                f"Ruolo non valido per '{name}': {role!r}. Ammessi: {', '.join(VALID_ROLES)}"
            )
        return {"role": explicit, "role_source": "explicit", "role_suggestion": None}

    semantic = _semantic_role(semantic_type)
    if semantic is not None:
        return {"role": semantic, "role_source": "semantic_type", "role_suggestion": None}

    if _is_temporal_type(duckdb_type):
        return {"role": "date", "role_source": "type", "role_suggestion": None}

    if is_primary_key:
        return {"role": "identifier", "role_source": "primary_key", "role_suggestion": None}

    if _name_suggests_identifier(name):
        return {"role": "unknown", "role_source": "name_heuristic", "role_suggestion": "identifier"}

    if _is_numeric_type(duckdb_type):
        return {"role": "metric", "role_source": "type", "role_suggestion": None}

    return {"role": "dimension", "role_source": "type", "role_suggestion": None}


def _json_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        as_float = float(value)
        return as_float if math.isfinite(as_float) else None
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return value
    return str(value)


def _pct(part: int, total: int) -> float | None:
    if total <= 0:
        return None
    return round(part * 100.0 / total, 4)


def _chunks(items: Sequence[Any], size: int) -> list[Sequence[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def _resolve_specs(
    described: list[dict[str, str]],
    columns: Sequence[ColumnSpec] | None,
    options: ProfileOptions,
) -> tuple[list[ColumnSpec], set[str], set[str]]:
    actual_types = {item["name"]: item["type"] for item in described}
    if columns is None:
        raw_specs = [ColumnSpec(name=item["name"], duckdb_type=item["type"]) for item in described]
    else:
        raw_specs = []
        seen: set[str] = set()
        for spec in columns:
            if spec.name in seen:
                raise ValueError(f"ColumnSpec duplicata: '{spec.name}'")
            seen.add(spec.name)
            if spec.name not in actual_types:
                raise ValueError(f"Colonna non trovata nella relazione: '{spec.name}'")
            raw_specs.append(
                ColumnSpec(
                    name=spec.name,
                    duckdb_type=actual_types[spec.name],
                    role=spec.role,
                    semantic_type=spec.semantic_type,
                    is_primary_key=spec.is_primary_key,
                )
            )

    if options.columns is not None:
        unknown = [name for name in options.columns if name not in actual_types]
        if unknown:
            raise ValueError(f"Colonne richieste non trovate: {unknown}")
        selected = set(options.columns)
        specs = [spec for spec in raw_specs if spec.name in selected]
        present = {spec.name for spec in specs}
        missing = sorted(selected - present)
        if missing:
            raise ValueError(f"Colonne richieste non incluse nelle ColumnSpec: {missing}")
    else:
        specs = raw_specs

    pk_columns = {col for key in options.primary_keys for col in key}
    deep_set: set[str] = set()
    if options.depth == "deep":
        if options.deep_columns is not None:
            deep_set = set(options.deep_columns)
            unknown_deep = sorted(deep_set - {spec.name for spec in specs})
            if unknown_deep:
                raise ValueError(
                    f"deep_columns non presenti tra le colonne profilate: {unknown_deep}"
                )
        elif options.columns is not None or columns is not None:
            # Una selezione generale esplicita (options.columns o ColumnSpec
            # passate) vale anche come selezione per il deep.
            deep_set = {spec.name for spec in specs}
        else:
            deep_set = set()
    if not specs:
        raise ValueError("Nessuna colonna da profilare")
    return specs, deep_set, pk_columns


def _profile_base_metrics(
    con: duckdb.DuckDBPyConnection,
    q_relation: str,
    specs: Sequence[ColumnSpec],
    *,
    exact_distinct: bool,
) -> dict[str, dict[str, Any]]:
    metrics: dict[str, dict[str, Any]] = {}
    distinct_expr = "COUNT(DISTINCT {col})" if exact_distinct else "APPROX_COUNT_DISTINCT({col})"

    for batch in _chunks(list(specs), _PROFILE_BATCH_SIZE):
        exprs: list[str] = []
        for idx, spec in enumerate(batch):
            col = q_ident(spec.name)
            exprs.append(
                f"COALESCE(SUM(CASE WHEN {col} IS NULL THEN 1 ELSE 0 END), 0) AS c{idx}_null"
            )
            if _is_string_type(spec.duckdb_type):
                exprs.append(
                    "COALESCE(SUM(CASE WHEN "
                    f"{col} IS NOT NULL AND TRIM(CAST({col} AS VARCHAR)) = '' "
                    f"THEN 1 ELSE 0 END), 0) AS c{idx}_empty"
                )
            exprs.append(f"{distinct_expr.format(col=col)} AS c{idx}_distinct")
            if _is_numeric_type(spec.duckdb_type):
                exprs.append(f"MIN({col}) AS c{idx}_min")
                exprs.append(f"MAX({col}) AS c{idx}_max")
                exprs.append(f"AVG(CAST({col} AS DOUBLE)) AS c{idx}_avg")
            elif _is_temporal_type(spec.duckdb_type):
                exprs.append(f"MIN({col}) AS c{idx}_min")
                exprs.append(f"MAX({col}) AS c{idx}_max")

        row = con.execute(f"SELECT {', '.join(exprs)} FROM {q_relation}").fetchone()
        values = dict(zip([d[0] for d in con.description], row or ()))
        for idx, spec in enumerate(batch):
            metrics[spec.name] = {
                "n_null": int(values.get(f"c{idx}_null") or 0),
                "n_empty": (
                    int(values.get(f"c{idx}_empty") or 0)
                    if _is_string_type(spec.duckdb_type)
                    else None
                ),
                "n_distinct": int(values.get(f"c{idx}_distinct") or 0),
                "min": values.get(f"c{idx}_min"),
                "max": values.get(f"c{idx}_max"),
                "avg": values.get(f"c{idx}_avg"),
            }
    return metrics


def _compute_quantiles(
    con: duckdb.DuckDBPyConnection,
    q_relation: str,
    specs: Sequence[ColumnSpec],
    quantiles: Sequence[float],
) -> dict[str, dict[str, Any]]:
    computed: dict[str, dict[str, Any]] = {}
    unique_q = sorted({float(q) for q in (*quantiles, 0.5)})
    q_list = ", ".join(f"{q:g}" for q in unique_q)
    if not specs:
        return computed
    for batch in _chunks(list(specs), _PROFILE_BATCH_SIZE):
        exprs = [
            f"quantile_cont(CAST({q_ident(spec.name)} AS DOUBLE), [{q_list}]) AS c{idx}_q"
            for idx, spec in enumerate(batch)
        ]
        row = con.execute(f"SELECT {', '.join(exprs)} FROM {q_relation}").fetchone()
        values = dict(zip([d[0] for d in con.description], row or ()))
        for idx, spec in enumerate(batch):
            raw_list = values.get(f"c{idx}_q") or []
            q_values = [_json_value(item) for item in raw_list]
            quantiles_map = {
                f"{q:g}": q_values[pos] if pos < len(q_values) else None
                for pos, q in enumerate(unique_q)
            }
            med_pos = unique_q.index(0.5)
            computed[spec.name] = {
                "median": q_values[med_pos] if med_pos < len(q_values) else None,
                "quantiles": quantiles_map,
            }
    return computed


def _compute_top_values(
    con: duckdb.DuckDBPyConnection,
    q_relation: str,
    spec: ColumnSpec,
    *,
    row_count: int,
    top_n: int,
) -> dict[str, Any]:
    col = q_ident(spec.name)
    query = (
        f"SELECT {col} AS value, COUNT(*) AS n FROM {q_relation} "
        f"WHERE {col} IS NOT NULL GROUP BY {col} "
        f"ORDER BY n DESC, value ASC LIMIT {int(top_n) + 1}"
    )
    rows = con.execute(query).fetchall()
    truncated = len(rows) > top_n
    rows = rows[:top_n]
    top_values = [
        {
            "value": _json_value(row[0]),
            "n": int(row[1]),
            "pct": _pct(int(row[1]), row_count),
        }
        for row in rows
    ]
    return {"top_values": top_values, "truncated": truncated}


def _check_explicit_keys(
    con: duckdb.DuckDBPyConnection,
    q_relation: str,
    keys: Sequence[tuple[str, ...]],
    available_columns: set[str],
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for key in keys:
        columns = list(key)
        missing = [name for name in columns if name not in available_columns]
        if missing:
            results.append(
                {
                    "columns": columns,
                    "duplicate_groups": None,
                    "mode": "exact",
                    "rows_in_duplicate_groups": None,
                    "skipped": f"missing_columns:{','.join(missing)}",
                    "unique": None,
                }
            )
            continue
        group_expr = ", ".join(q_ident(name) for name in columns)
        query = (
            "SELECT COUNT(*) AS groups, COALESCE(SUM(n), 0) AS rows "
            f"FROM (SELECT COUNT(*) AS n FROM {q_relation} "
            f"GROUP BY {group_expr} HAVING COUNT(*) > 1) t"
        )
        row = con.execute(query).fetchone() or (0, 0)
        groups = int(row[0] or 0)
        duplicate_rows = int(row[1] or 0)
        results.append(
            {
                "columns": columns,
                "duplicate_groups": groups,
                "mode": "exact",
                "rows_in_duplicate_groups": duplicate_rows,
                "skipped": None,
                "unique": groups == 0,
            }
        )
    return results


def _compute_row_duplicates(
    con: duckdb.DuckDBPyConnection,
    q_relation: str,
    *,
    row_count: int,
    limit: int,
) -> dict[str, Any]:
    if row_count == 0:
        return {"distinct_rows": 0, "excess_rows": 0, "mode": "exact", "skipped": None}
    if row_count > limit:
        return {
            "distinct_rows": None,
            "excess_rows": None,
            "mode": "exact",
            "skipped": f"row_count({row_count})>duplicate_row_limit({limit})",
        }
    row = con.execute(
        f"SELECT COUNT(*) FROM (SELECT * FROM {q_relation} GROUP BY ALL) g"
    ).fetchone() or (0,)
    distinct_rows = int(row[0] or 0)
    excess_rows = row_count - distinct_rows
    return {
        "distinct_rows": distinct_rows,
        "excess_rows": excess_rows,
        "mode": "exact",
        "skipped": None,
    }


def profile_table(
    con: duckdb.DuckDBPyConnection,
    relation_name: str,
    *,
    columns: Sequence[ColumnSpec] | None = None,
    options: ProfileOptions | None = None,
    layer: str = "file",
    dataset: str | None = None,
    year: int | None = None,
    table: str | None = None,
    source: dict[str, Any] | None = None,
) -> TableProfile:
    """Profila una relazione DuckDB esistente senza modificarla.

    Read-only: esegue solo SELECT/DESCRIBE sulla relazione indicata.
    """
    opts = options or ProfileOptions()
    if not isinstance(opts, ProfileOptions):
        raise TypeError("options deve essere un ProfileOptions")
    q_relation = q_ident(relation_name)
    described = _describe_columns(con, relation_name)
    specs, deep_set, pk_columns = _resolve_specs(described, columns, opts)
    available_columns = {item["name"] for item in described}

    row_count = int(con.execute(f"SELECT COUNT(*) FROM {q_relation}").fetchone()[0])
    if opts.exact_distinct is None:
        exact_distinct = row_count <= _EXACT_DISTINCT_ROW_LIMIT
    else:
        exact_distinct = bool(opts.exact_distinct)
    distinct_mode = "exact" if exact_distinct else "approx"

    base_metrics = _profile_base_metrics(con, q_relation, specs, exact_distinct=exact_distinct)

    notes: list[str] = []
    if len(specs) < len(described):
        notes.append(f"columns: subset ({len(specs)}/{len(described)})")
    if row_count == 0:
        notes.append("empty table: percentuali e statistiche marcate null/skipped")
    if not exact_distinct:
        notes.append(
            "cardinality: approx distinct (APPROX_COUNT_DISTINCT; "
            f"exact_distinct_row_limit={_EXACT_DISTINCT_ROW_LIMIT}); "
            "unique/candidate keys non verificati"
        )
    if opts.depth == "deep":
        if not deep_set:
            notes.append("deep: no columns selected; per-column deep stats skipped")
        elif len(deep_set) < len(specs):
            notes.append(f"deep: subset ({len(deep_set)}/{len(specs)} colonne)")

    deep_numeric_specs = [
        spec
        for spec in specs
        if opts.depth == "deep"
        and spec.name in deep_set
        and _is_numeric_type(spec.duckdb_type)
        and row_count > 0
        and base_metrics[spec.name]["n_null"] < row_count
    ]
    quantile_results: dict[str, dict[str, Any]] = {}
    if deep_numeric_specs:
        quantile_results = _compute_quantiles(con, q_relation, deep_numeric_specs, opts.quantiles)

    columns_profiles: dict[str, dict[str, Any]] = {}
    column_groups: dict[str, list[str]] = {role: [] for role in _ROLE_ORDER}
    distinct_by_column: dict[str, int] = {}

    for spec in specs:
        metrics = base_metrics[spec.name]
        n_null = int(metrics["n_null"])
        n_distinct = int(metrics["n_distinct"])
        distinct_by_column[spec.name] = n_distinct
        is_primary_key = spec.name in pk_columns or bool(spec.is_primary_key)
        role_decision = classify_column_role(
            spec.name,
            spec.duckdb_type,
            role=spec.role,
            semantic_type=spec.semantic_type,
            is_primary_key=is_primary_key,
        )
        role = str(role_decision["role"] or "unknown")
        column_groups[role].append(spec.name)
        skipped: dict[str, str] = {}
        is_container = _is_container_type(spec.duckdb_type)

        completeness: dict[str, Any] = {
            "n_rows": row_count,
            "n_null": n_null,
            "null_pct": _pct(n_null, row_count),
            "n_empty_strings": metrics["n_empty"],
            "empty_strings_pct": (
                _pct(int(metrics["n_empty"]), row_count) if metrics["n_empty"] is not None else None
            ),
        }
        if metrics["n_empty"] is None:
            skipped["completeness.empty_strings"] = (
                "unsupported_type" if is_container else "not_string"
            )
        if row_count == 0:
            skipped["completeness.null_pct"] = "empty_table"
            if metrics["n_empty"] is not None:
                skipped["completeness.empty_strings_pct"] = "empty_table"

        cardinality: dict[str, Any] = {
            "n_distinct": n_distinct,
            "mode": distinct_mode,
            "distinct_ratio": (round(n_distinct / row_count, 6) if row_count > 0 else None),
            "unique": None,
        }
        if row_count == 0:
            skipped["cardinality.distinct_ratio"] = "empty_table"
            skipped["cardinality.unique"] = "empty_table"
        elif exact_distinct:
            cardinality["unique"] = bool(n_null == 0 and n_distinct == row_count)
        else:
            skipped["cardinality.unique"] = "approx_distinct"

        # --- Numeric ---
        numeric: dict[str, Any] | None = None
        if is_container:
            skipped["numeric"] = "unsupported_type"
        elif _is_numeric_type(spec.duckdb_type):
            numeric = {
                "min": _json_value(metrics["min"]),
                "max": _json_value(metrics["max"]),
                "mean": _json_value(metrics["avg"]),
                "median": None,
                "quantiles": None,
            }
            if row_count == 0:
                for field in ("min", "max", "mean"):
                    skipped[f"numeric.{field}"] = "empty_table"
                skipped["numeric.median"] = "empty_table"
                skipped["numeric.quantiles"] = "empty_table"
            elif n_null >= row_count:
                for field in ("min", "max", "mean", "median", "quantiles"):
                    skipped[f"numeric.{field}"] = "all_null"
            else:
                if opts.depth != "deep":
                    skipped["numeric.median"] = "depth=standard"
                    skipped["numeric.quantiles"] = "depth=standard"
                elif spec.name not in deep_set:
                    skipped["numeric.median"] = "not_in_deep_columns"
                    skipped["numeric.quantiles"] = "not_in_deep_columns"
                elif spec.name in quantile_results:
                    numeric["median"] = quantile_results[spec.name]["median"]
                    numeric["quantiles"] = quantile_results[spec.name]["quantiles"]
                else:
                    skipped["numeric.median"] = "not_computed"
                    skipped["numeric.quantiles"] = "not_computed"
        else:
            skipped["numeric"] = "not_numeric"

        # --- Temporal (solo min/max: niente missing periods senza contratto) ---
        temporal: dict[str, Any] | None = None
        if is_container:
            skipped["temporal"] = "unsupported_type"
        elif _is_temporal_type(spec.duckdb_type):
            temporal = {
                "min": _json_value(metrics["min"]),
                "max": _json_value(metrics["max"]),
            }
            if row_count == 0:
                skipped["temporal.min"] = "empty_table"
                skipped["temporal.max"] = "empty_table"
            elif n_null >= row_count:
                skipped["temporal.min"] = "all_null"
                skipped["temporal.max"] = "all_null"
        else:
            skipped["temporal"] = "not_temporal"

        # --- Categorical / top-N ---
        categorical: dict[str, Any] | None = None
        is_categorical = (
            not is_container
            and not _is_numeric_type(spec.duckdb_type)
            and not _is_temporal_type(spec.duckdb_type)
            and role != "metric"
        )
        if is_container:
            skipped["categorical.top_values"] = "unsupported_type"
        elif not is_categorical:
            skipped["categorical.top_values"] = "metric" if role == "metric" else "temporal"
        elif row_count == 0:
            categorical = {"top_values": [], "truncated": False}
            skipped["categorical.top_values"] = "empty_table"
        else:
            deep_selected = opts.depth == "deep" and spec.name in deep_set
            above_cap = n_distinct > opts.categorical_cardinality_limit
            if above_cap and not deep_selected:
                skipped["categorical.top_values"] = (
                    f"cardinality_above_limit({n_distinct}>{opts.categorical_cardinality_limit})"
                )
            else:
                categorical = _compute_top_values(
                    con,
                    q_relation,
                    spec,
                    row_count=row_count,
                    top_n=opts.top_n,
                )

        columns_profiles[spec.name] = {
            "cardinality": cardinality,
            "categorical": categorical,
            "completeness": completeness,
            "duckdb_type": spec.duckdb_type,
            "name": spec.name,
            "numeric": numeric,
            "role": role,
            "role_source": role_decision["role_source"],
            "role_suggestion": role_decision["role_suggestion"],
            "semantic_type": spec.semantic_type,
            "skipped": dict(sorted(skipped.items())),
            "temporal": temporal,
        }

    explicit_keys = _check_explicit_keys(con, q_relation, opts.primary_keys, available_columns)

    if opts.include_duplicates and opts.depth == "deep":
        row_duplicates = _compute_row_duplicates(
            con,
            q_relation,
            row_count=row_count,
            limit=opts.duplicate_row_limit,
        )
        if row_duplicates["skipped"]:
            notes.append(f"duplicates.rows: skipped ({row_duplicates['skipped']})")
    else:
        row_duplicates = {
            "distinct_rows": None,
            "excess_rows": None,
            "mode": "exact",
            "skipped": "not_requested" if not opts.include_duplicates else "depth=standard",
        }

    candidate_keys: list[dict[str, Any]] = []
    if exact_distinct:
        for spec in sorted(specs, key=lambda item: item.name):
            profile = columns_profiles[spec.name]
            if spec.name in pk_columns:
                continue
            if profile["role"] not in {"identifier", "geography"} and (
                profile["role_suggestion"] != "identifier"
            ):
                continue
            if row_count == 0:
                continue
            if (
                profile["completeness"]["n_null"] == 0
                and distinct_by_column[spec.name] == row_count
            ):
                candidate_keys.append(
                    {
                        "columns": [spec.name],
                        "mode": "exact",
                        "unique": True,
                    }
                )

    duplicates = {
        "candidate_single_columns": candidate_keys,
        "candidate_single_columns_skipped": (None if exact_distinct else "distinct_mode=approx"),
        "definitions": {
            "excess_rows": "row_count - distinct_rows (full-row duplicates beyond first occurrence)",
            "rows_in_duplicate_groups": "rows belonging to key groups with count > 1",
        },
        "keys": explicit_keys,
        "rows": row_duplicates,
    }

    options_dict = opts.to_dict()
    options_dict["distinct_mode"] = distinct_mode

    structure = {
        "column_count": len(specs),
        "columns": [
            {
                "duckdb_type": spec.duckdb_type,
                "name": spec.name,
                "role": columns_profiles[spec.name]["role"],
            }
            for spec in specs
        ],
        "row_count": row_count,
    }

    return TableProfile(
        profile_schema_version=PROFILE_SCHEMA_VERSION,
        layer=layer,
        dataset=dataset,
        year=year,
        table=table,
        source=dict(source)
        if source is not None
        else {"kind": "relation", "relation": relation_name},
        options=options_dict,
        structure=structure,
        columns=columns_profiles,
        column_groups={role: sorted(column_groups[role]) for role in _ROLE_ORDER},
        duplicates=duplicates,
        notes=tuple(notes),
    )


def _profile_parquet_on(
    con: duckdb.DuckDBPyConnection,
    *,
    path_expr: str,
    source_path: str,
    options: ProfileOptions | None,
    columns: Sequence[ColumnSpec] | None,
    layer: str,
    dataset: str | None,
    year: int | None,
    table: str | None,
    source: dict[str, Any] | None,
) -> TableProfile:
    con.execute(f"CREATE OR REPLACE TEMP VIEW __profile_source AS SELECT * FROM {path_expr}")
    source_payload = (
        dict(source) if source is not None else {"kind": "parquet", "path": source_path}
    )
    return profile_table(
        con,
        "__profile_source",
        columns=columns,
        options=options,
        layer=layer,
        dataset=dataset,
        year=year,
        table=table,
        source=source_payload,
    )


def profile_parquet(
    path: str | Path,
    *,
    options: ProfileOptions | None = None,
    columns: Sequence[ColumnSpec] | None = None,
    layer: str = "file",
    dataset: str | None = None,
    year: int | None = None,
    table: str | None = None,
    source: dict[str, Any] | None = None,
    memory_limit: str | None = None,
) -> TableProfile:
    """Profila un file Parquet locale o remoto (``gs://``/``s3://``/``https://``).

    Gli URI GCS/S3 vengono convertiti nell'URL pubblico HTTPS
    ``https://storage.googleapis.com/...`` e letti via ``gcs_connect``, senza
    passare il path da ``Path`` (che ne distruggerebbe lo schema).
    """
    raw_path = str(path)
    if raw_path.startswith(("gs://", "s3://")):
        read_url = public_url(raw_path)
        if memory_limit is not None:
            with parquet_connect(read_url, memory_limit=memory_limit) as con:
                return _profile_parquet_on(
                    con,
                    path_expr=f"read_parquet('{sql_literal(read_url)}')",
                    source_path=raw_path,
                    options=options,
                    columns=columns,
                    layer=layer,
                    dataset=dataset,
                    year=year,
                    table=table,
                    source=source,
                )
        with gcs_connect(read_url) as con:
            return _profile_parquet_on(
                con,
                path_expr=f"read_parquet('{sql_literal(read_url)}')",
                source_path=raw_path,
                options=options,
                columns=columns,
                layer=layer,
                dataset=dataset,
                year=year,
                table=table,
                source=source,
            )
    if raw_path.startswith(("https://", "http://")):
        if memory_limit is not None:
            with parquet_connect(raw_path, memory_limit=memory_limit) as con:
                return _profile_parquet_on(
                    con,
                    path_expr=f"read_parquet('{sql_literal(raw_path)}')",
                    source_path=raw_path,
                    options=options,
                    columns=columns,
                    layer=layer,
                    dataset=dataset,
                    year=year,
                    table=table,
                    source=source,
                )
        with gcs_connect(raw_path) as con:
            return _profile_parquet_on(
                con,
                path_expr=f"read_parquet('{sql_literal(raw_path)}')",
                source_path=raw_path,
                options=options,
                columns=columns,
                layer=layer,
                dataset=dataset,
                year=year,
                table=table,
                source=source,
            )
    parquet_path = Path(path)
    assert_published_file(path)
    with safe_connect(config=duckdb_config_for_limit(memory_limit)) as con:
        return _profile_parquet_on(
            con,
            path_expr=f"read_parquet('{sql_path(parquet_path)}')",
            source_path=str(parquet_path),
            options=options,
            columns=columns,
            layer=layer,
            dataset=dataset,
            year=year,
            table=table,
            source=source,
        )
