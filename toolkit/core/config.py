"""Pipeline configuration — loaded from dataset.yml.

Replaces the previous Pydantic-based config_models (24 models, 9 files, ~1.100 righe)
with simple dataclasses in a single file (~280 righe).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Any, NamedTuple


class _DictNS(dict):
    """A dict that also supports attribute access (cfg.validation.fail_on_error)."""

    def __getattr__(self, name: str) -> object:
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name)

    def __setattr__(self, name: str, value: object) -> None:
        self[name] = value


def _dict2ns(d: dict) -> _DictNS:
    """Convert a nested dict to _DictNS for attribute access."""
    result = _DictNS()
    for k, v in d.items():
        if isinstance(v, dict):
            result[k] = _dict2ns(v)
        else:
            result[k] = v
    return result


# ---------------------------------------------------------------------------
# Coercion helpers
# ---------------------------------------------------------------------------


def parse_bool(value: Any, field_name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in {0, 1}:
        return bool(value)
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"true", "1", "yes", "y"}:
            return True
        if normalized in {"false", "0", "no", "n"}:
            return False
    raise ValueError(f"{field_name} must be a boolean-like value: true/false, 1/0, yes/no")


def ensure_str_list(value: Any, field_name: str) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        if not all(isinstance(item, str) for item in value):
            raise ValueError(f"{field_name} must be a string or a list of strings")
        return list(value)
    raise ValueError(f"{field_name} must be a string or a list of strings")


def _ensure_int_list(value: Any, field_name: str) -> list[int]:
    if value is None:
        return []
    if isinstance(value, int):
        return [value]
    if isinstance(value, list):
        return [int(v) for v in value]
    raise ValueError(f"{field_name} must be an int or a list of ints")


def reject_unknown_keys(value: dict, known: set[str], field_name: str) -> None:
    """Fallisce su chiavi non riconosciute invece di scartarle in silenzio."""
    unknown = sorted(set(value) - known)
    if unknown:
        raise ValueError(f"{field_name}: unknown key(s) {unknown}; allowed keys: {sorted(known)}")


# DuckDB scrive i row group a multipli di STANDARD_VECTOR_SIZE (2048 righe):
# valori più piccoli vengono alzati in silenzio, quindi un `row_group_size: 256`
# sembrerebbe applicato e non farebbe nulla. Meglio rifiutarlo.
_ROW_GROUP_MIN = 2048


def _optional_row_group_size(value: Any) -> int | None:
    """Valida `mart.tables[].row_group_size`."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"mart.tables[].row_group_size must be an int, got {value!r}")
    if value < _ROW_GROUP_MIN:
        raise ValueError(
            f"mart.tables[].row_group_size={value} non valido: DuckDB non scende "
            f"sotto {_ROW_GROUP_MIN} righe per row group (STANDARD_VECTOR_SIZE). "
            "La granularità si ottiene dichiarando una tabella con meno righe."
        )
    return value


# ── Fetch incrementale (raw.sources[].incremental) ──────────────────────
# Contratto validato al load: validate/inspect lo vedono, non solo il run.
_INCREMENTAL_KEYS = {"key_expr", "key_column", "key_literal"}

# ── Fingerprint fonte (raw.sources[].freshness) ──────────────────────────
# `probe` = validatori HTTP (ETag/Last-Modified) prima del download.
_FRESHNESS_MODES = {"probe"}


def _validate_freshness(mode: Any, stype: str, field_name: str) -> str | None:
    """Valida ``freshness`` al load: un valore inerte in silenzio è peggio."""
    if mode is None:
        return None
    if not isinstance(mode, str) or mode not in _FRESHNESS_MODES:
        raise ValueError(
            f"{field_name}.freshness must be one of: {sorted(_FRESHNESS_MODES)}; got {mode!r}"
        )
    from toolkit.core.source_types import supports_probe

    if not supports_probe(stype):
        raise ValueError(
            f"{field_name}.freshness: il source type '{stype}' non espone validatori "
            f"(HEAD); tipi supportati: quelli con probe=true nel contratto"
        )
    return mode


# Contratto `raw.sources[].type: script`.
# `filename` e `upstream_url` sono metadata: il primo nomina il file in out/,
# il secondo è letto da source-observatory/scripts/catalog/upstream.py.
_SCRIPT_ARGS_KEYS = frozenset({"command", "output", "filename", "upstream_url"})
_SCRIPT_ARGS_REQUIRED = ("command", "output")
_SCRIPT_ARGS_OPTIONAL = ("filename", "upstream_url")
# Scopo dichiarato di `type: script` (vedi docs/config-schema.md).
SCRIPT_PURPOSES = frozenset(
    {
        "archive_select",
        "multi_source_union",
        "split_parts_join",
        "multi_url",
        "api_harvest",
        "url_discovery",
        "format_parse",
        "web_flow",
        "chunked_download",
        "other",
    }
)


def _validate_script_args(args: Any, field_name: str) -> None:
    """Valida ``args`` di ``type: script`` al load (fail-fast, path completo)."""
    if not isinstance(args, dict):
        raise ValueError(f"{field_name}.args must be a mapping")
    unknown = sorted(set(args) - _SCRIPT_ARGS_KEYS)
    if unknown:
        raise ValueError(
            f"{field_name}.args: unknown key(s) {unknown}; "
            f"allowed keys: {sorted(_SCRIPT_ARGS_KEYS)}"
        )
    for key in _SCRIPT_ARGS_REQUIRED:
        value = args.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name}.args.{key} is required and must be a non-empty string")
    for key in _SCRIPT_ARGS_OPTIONAL:
        if key in args:
            value = args[key]
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field_name}.args.{key} must be a non-empty string")


def _validate_script_meta(purpose: Any, reason: Any, field_name: str, stype: str) -> None:
    """Valida ``purpose``/``reason`` (ammessi solo su ``type: script``)."""
    if stype != "script":
        for key, value in (("purpose", purpose), ("reason", reason)):
            if value is not None:
                raise ValueError(f"{field_name}.{key} è supportato solo da type=script")
        return
    if purpose is not None:
        if not isinstance(purpose, str) or purpose not in SCRIPT_PURPOSES:
            raise ValueError(
                f"{field_name}.purpose must be one of: {sorted(SCRIPT_PURPOSES)}; got {purpose!r}"
            )
    if reason is not None:
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"{field_name}.reason must be a non-empty string")


def _args_contain(args: Any, needle: str) -> bool:
    """True se ``needle`` compare in un valore stringa di ``args`` (ricorsivo)."""
    if isinstance(args, str):
        return needle in args
    if isinstance(args, dict):
        return any(_args_contain(v, needle) for v in args.values())
    if isinstance(args, (list, tuple)):
        return any(_args_contain(v, needle) for v in args)
    return False


def _validate_incremental(incremental: dict, args: Any, field_name: str) -> None:
    unknown = sorted(set(incremental) - _INCREMENTAL_KEYS)
    if unknown:
        raise ValueError(
            f"{field_name}.incremental: unknown key(s) {unknown}; "
            f"allowed keys: {sorted(_INCREMENTAL_KEYS)}"
        )
    key_expr = incremental.get("key_expr")
    if not isinstance(key_expr, str) or not key_expr:
        raise ValueError(f"{field_name}.incremental.key_expr is required (es. 'STR(?data)')")
    key_column = incremental.get("key_column")
    if not isinstance(key_column, str) or not key_column:
        raise ValueError(f"{field_name}.incremental.key_column is required (es. 'data')")
    key_literal = incremental.get("key_literal", "auto")
    if key_literal not in {"auto", "uri", "string", "number"}:
        raise ValueError(
            f"{field_name}.incremental.key_literal must be one of: auto, uri, string, number"
        )
    # Senza {since} il fetch è full e verrebbe accodato al baseline: fail-fast.
    if not _args_contain(args, "{since}"):
        raise ValueError(
            f"{field_name}.incremental: la query deve contenere il placeholder "
            "{since} (altrimenti il full verrebbe accodato al baseline)"
        )


# ---------------------------------------------------------------------------
# Config dataclasses
# ---------------------------------------------------------------------------


@dataclass
class RangeRuleConfig:
    min: float | None = None
    max: float | None = None


@dataclass
class TransitionConfig:
    max_row_drop_pct: float | None = None
    warn_removed_columns: bool = True
    fail_on_row_drop_exceeded: bool = True

    def __post_init__(self) -> None:
        self.warn_removed_columns = parse_bool(
            self.warn_removed_columns, "transition.warn_removed_columns"
        )
        self.fail_on_row_drop_exceeded = parse_bool(
            self.fail_on_row_drop_exceeded, "transition.fail_on_row_drop_exceeded"
        )


@dataclass
class CleanValidationSpec:
    """Validation rules extracted from clean section of dataset.yml."""

    required_columns: list[str] = field(default_factory=list)
    primary_key: list[str] = field(default_factory=list)
    not_null: list[str] = field(default_factory=list)
    ranges: dict[str, RangeRuleConfig] = field(default_factory=dict)
    max_null_pct: dict[str, float] = field(default_factory=dict)
    min_rows: int | None = None
    promotion: TransitionConfig | None = None
    infer_not_null: bool = False
    infer_not_null_exclude: list[str] = field(default_factory=list)

    @staticmethod
    def from_dict(d: dict | None) -> CleanValidationSpec | None:
        if not d:
            return None
        ranges = {}
        for k, v in (d.get("ranges") or {}).items():
            if isinstance(v, dict):
                ranges[k] = RangeRuleConfig(
                    **{kk: vv for kk, vv in v.items() if kk in ("min", "max")}
                )
            else:
                ranges[k] = v
        promote = d.get("promotion") or d.get("transition")
        return CleanValidationSpec(
            required_columns=ensure_str_list(d.get("required_columns", []), "required_columns"),
            primary_key=ensure_str_list(d.get("primary_key", []), "primary_key"),
            not_null=ensure_str_list(d.get("not_null", []), "not_null"),
            ranges=ranges,
            max_null_pct=d.get("max_null_pct", {}),
            min_rows=d.get("min_rows"),
            promotion=TransitionConfig(**promote)
            if promote and isinstance(promote, dict)
            else None,
            infer_not_null=parse_bool(
                d.get("infer_not_null", False), "clean.validate.infer_not_null"
            ),
            infer_not_null_exclude=ensure_str_list(
                d.get("infer_not_null_exclude", []), "infer_not_null_exclude"
            ),
        )


@dataclass
class MartTableRuleConfig:
    required_columns: list[str] = field(default_factory=list)
    not_null: list[str] = field(default_factory=list)
    primary_key: list[str] = field(default_factory=list)
    ranges: dict[str, RangeRuleConfig] = field(default_factory=dict)
    max_null_pct: dict[str, float] = field(default_factory=dict)
    min_rows: int | None = None

    @staticmethod
    def from_dict(d: dict | None) -> MartTableRuleConfig | None:
        if not d:
            return None
        ranges = {}
        for k, v in (d.get("ranges") or {}).items():
            if isinstance(v, dict):
                ranges[k] = RangeRuleConfig(
                    **{kk: vv for kk, vv in v.items() if kk in ("min", "max")}
                )
            else:
                ranges[k] = v
        return MartTableRuleConfig(
            required_columns=ensure_str_list(d.get("required_columns", []), "required_columns"),
            not_null=ensure_str_list(d.get("not_null", []), "not_null"),
            primary_key=ensure_str_list(d.get("primary_key", []), "primary_key"),
            ranges=ranges,
            max_null_pct=d.get("max_null_pct", {}),
            min_rows=d.get("min_rows"),
        )


@dataclass
class MartValidationSpec:
    required_tables: list[str] = field(default_factory=list)
    table_rules: dict[str, MartTableRuleConfig] = field(default_factory=dict)
    transition: TransitionConfig = field(default_factory=TransitionConfig)

    @staticmethod
    def from_dict(d: dict | None) -> MartValidationSpec | None:
        if not d:
            return None
        rules = {}
        for k, v in (d.get("table_rules") or {}).items():
            if isinstance(v, dict):
                rules[k] = MartTableRuleConfig.from_dict(v) or MartTableRuleConfig()
            else:
                rules[k] = v
        trans = d.get("transition") or d.get("transition")
        trans_obj = (
            TransitionConfig(**trans) if trans and isinstance(trans, dict) else TransitionConfig()
        )
        return MartValidationSpec(
            required_tables=ensure_str_list(d.get("required_tables", []), "required_tables"),
            table_rules=rules,
            transition=trans_obj,
        )


@dataclass
class DuckDBConfig:
    """Configurazione motore DuckDB per il dataset (blocco ``duckdb:``).

    Es. ``duckdb.memory_limit: "4GB"`` per dataset con join pesanti
    (il default lab è 2GB via safe_connect).
    """

    memory_limit: str | None = None

    @staticmethod
    def from_dict(d: dict | None) -> DuckDBConfig | None:
        if not d:
            return None
        return DuckDBConfig(memory_limit=d.get("memory_limit"))


@dataclass
class CleanReadConfig:
    source: str = "auto"
    mode: str | None = None
    include: list[str] | None = None
    glob: str = "*"
    prefer_from_raw_run: bool = True
    allow_ambiguous: bool = False
    delim: str | None = None
    header: bool = True
    encoding: str | None = None
    decimal: str | None = None
    thousands: str | None = None
    skip: int | None = None
    auto_detect: bool | None = None
    quote: str | None = None
    escape: str | None = None
    comment: str | None = None
    ignore_errors: bool | None = None
    dateformat: str | None = None
    timestampformat: str | None = None
    strict_mode: bool | None = None
    null_padding: bool | None = None
    all_varchar: bool | None = None
    parallel: bool | None = None
    nullstr: str | list[str] | None = None
    columns: dict[str, str] | None = None
    normalize_rows_to_columns: bool = False
    align_by_header: bool = False
    trim_whitespace: bool = True
    sample_size: int | None = None
    # int/str (nome esatto), glob case-insensitive, o lista di fogli da concatenare
    sheet_name: str | int | list[str | int] | None = None
    # Excel: False preserva le celle "NA"/"N/A" (pandas le tratterebbe come NULL)
    keep_default_na: bool | None = None
    allow_rejected_rows: bool | None = None
    # Provenienza per riga: espone `__source_file` (nome del file raw) nella
    # view raw_input. Serve ai dataset con risorse full + delta, dove la
    # sostituzione va fatta per chiave applicativa e non per riga.
    source_file: bool = False

    def __post_init__(self) -> None:
        if self.align_by_header and not self.normalize_rows_to_columns:
            raise ValueError("align_by_header=true requires normalize_rows_to_columns=true")

    @staticmethod
    def from_dict(d: dict | None) -> CleanReadConfig | None:
        if d is None:
            return None
        if not isinstance(d, dict):
            raise ValueError("clean.read must be a mapping")
        if not d:
            return None
        return CleanReadConfig(**d)


@dataclass
class CleanValidateConfig:
    """Validation rules inside clean section — corresponds to clean.validate.* in YAML."""

    primary_key: list[str] = field(default_factory=list)
    not_null: list[str] = field(default_factory=list)
    ranges: dict[str, RangeRuleConfig] = field(default_factory=dict)
    max_null_pct: dict[str, float] = field(default_factory=dict)
    min_rows: int | None = None
    promotion: TransitionConfig | None = None
    infer_not_null: bool = False
    infer_not_null_exclude: list[str] = field(default_factory=list)

    @staticmethod
    def from_dict(d: dict | None) -> CleanValidateConfig | None:
        if d is None:
            return None
        if not isinstance(d, dict):
            raise ValueError("clean.validate must be a mapping")
        if not d:
            return None
        ranges = {}
        for k, v in (d.get("ranges") or {}).items():
            if isinstance(v, dict):
                ranges[k] = RangeRuleConfig(
                    **{kk: vv for kk, vv in v.items() if kk in ("min", "max")}
                )
            else:
                ranges[k] = v
        promote = d.get("promotion") or d.get("transition")
        return CleanValidateConfig(
            primary_key=ensure_str_list(d.get("primary_key", []), "primary_key"),
            not_null=ensure_str_list(d.get("not_null", []), "not_null"),
            ranges=ranges,
            max_null_pct=d.get("max_null_pct", {}),
            min_rows=d.get("min_rows"),
            promotion=TransitionConfig(**promote)
            if promote and isinstance(promote, dict)
            else None,
            infer_not_null=parse_bool(
                d.get("infer_not_null", False), "clean.validate.infer_not_null"
            ),
            infer_not_null_exclude=ensure_str_list(
                d.get("infer_not_null_exclude", []), "infer_not_null_exclude"
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        """Replacement for old Pydantic model_dump()."""
        result: dict[str, Any] = {}
        if self.primary_key:
            result["primary_key"] = self.primary_key
        if self.not_null:
            result["not_null"] = self.not_null
        if self.ranges:
            result["ranges"] = {k: {"min": r.min, "max": r.max} for k, r in self.ranges.items()}
        if self.max_null_pct:
            result["max_null_pct"] = self.max_null_pct
        if self.min_rows is not None:
            result["min_rows"] = self.min_rows
        if self.promotion:
            result["promotion"] = asdict(self.promotion)
        if self.infer_not_null:
            result["infer_not_null"] = True
        if self.infer_not_null_exclude:
            result["infer_not_null_exclude"] = self.infer_not_null_exclude
        return result


@dataclass
class CleanConfig:
    sql: str | Path | None = None
    read_mode: str = "fallback"
    read_source: str = "auto"
    read: CleanReadConfig | None = None
    # Override di `clean.read` per singolo anno: {2026: {parallel: false}}.
    # Serve ai dataset multi-anno in cui un anno ha file sporchi e gli altri no.
    read_by_year: dict[str, dict[str, Any]] | None = None
    required_columns: list[str] = field(default_factory=list)
    validate: CleanValidateConfig | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @staticmethod
    def from_dict(d: dict | None) -> CleanConfig:
        if d is None:
            return CleanConfig()
        if not isinstance(d, dict):
            raise ValueError("clean must be a mapping")
        if not d:
            return CleanConfig()
        validate = CleanValidateConfig.from_dict(d.get("validate"))
        read = CleanReadConfig.from_dict(d.get("read"))
        raw_by_year = d.get("read_by_year")
        if raw_by_year is not None and not isinstance(raw_by_year, dict):
            raise ValueError("clean.read_by_year must be a mapping year -> read options")
        if raw_by_year and any(not isinstance(v, dict) for v in raw_by_year.values()):
            raise ValueError("clean.read_by_year values must be mappings of read options")
        read_by_year = {str(k): dict(v) for k, v in raw_by_year.items()} if raw_by_year else None
        if read_by_year:
            from toolkit.core.csv_read import ALLOWED_READ_CSV_KEYS

            unknown = sorted(
                {key for opts in read_by_year.values() for key in opts} - ALLOWED_READ_CSV_KEYS
            )
            if unknown:
                raise ValueError(
                    f"clean.read_by_year: opzioni non supportate {unknown}. "
                    f"Ammesse: {sorted(ALLOWED_READ_CSV_KEYS)}"
                )
        known = {
            "sql",
            "read_mode",
            "read_source",
            "read",
            "read_by_year",
            "required_columns",
            "validate",
        }
        extra = {k: v for k, v in d.items() if k not in known}
        return CleanConfig(
            sql=d.get("sql"),
            read_mode=d.get("read_mode", "fallback"),
            read_source=d.get("read_source", "auto"),
            read=read,
            read_by_year=read_by_year,
            required_columns=ensure_str_list(
                d.get("required_columns", []), "clean.required_columns"
            ),
            validate=validate,
            extra=extra,
        )


@dataclass
class MartTableConfig:
    name: str = ""
    sql: str | Path = ""
    years: list[int] | None = None
    source_layer: str = "clean"
    source_table: str | None = None
    # Righe per row group nel parquet di output (None = default DuckDB,
    # 122.880). Serve alle tabelle lette per chiave da file remoti: il row
    # group è l'unità minima che un lettore deve scaricare, e il default
    # mette un'intera tabella in un blocco solo.
    row_group_size: int | None = None
    # Tabella intermedia del compose: si materializza (le tabelle successive
    # la leggono nella stessa sessione e il parquet resta in out/), ma NON
    # entra nel contratto pubblico né nel registry. Serve a dichiarare lo
    # staging senza gonfiare il catalogo con artefatti che nessun consumer
    # deve leggere.
    internal: bool = False

    @staticmethod
    def from_dict(d: dict) -> MartTableConfig:
        sql_val = d.get("sql", "")
        return MartTableConfig(
            name=str(d.get("name", "")),
            sql=Path(sql_val) if isinstance(sql_val, str) else sql_val,
            years=_ensure_int_list(d.get("years"), "mart.tables[].years") or None,
            source_layer=d.get("source_layer", "clean"),
            source_table=d.get("source_table"),
            row_group_size=_optional_row_group_size(d.get("row_group_size")),
            internal=bool(d.get("internal", False)),
        )


@dataclass
class MartValidateConfig:
    table_rules: dict[str, MartTableRuleConfig] = field(default_factory=dict)
    transition: TransitionConfig = field(
        default_factory=lambda: TransitionConfig(warn_removed_columns=False)
    )

    @staticmethod
    def from_dict(d: dict | None) -> MartValidateConfig | None:
        if d is None:
            return None
        if not isinstance(d, dict):
            raise ValueError("mart.validate must be a mapping")
        if not d:
            return None
        rules = {}
        rules_raw = d.get("table_rules") or {}
        if not isinstance(rules_raw, dict):
            raise ValueError("mart.validate.table_rules must be a mapping")
        for k, v in rules_raw.items():
            if isinstance(v, dict):
                rules[k] = MartTableRuleConfig.from_dict(v) or MartTableRuleConfig()
            else:
                rules[k] = v
        trans = d.get("transition") or d.get("transition")
        trans_obj = (
            TransitionConfig(**trans)
            if trans and isinstance(trans, dict)
            else TransitionConfig(warn_removed_columns=False)
        )
        return MartValidateConfig(table_rules=rules, transition=trans_obj)

    def to_dict(self) -> dict[str, Any]:
        """Replacement for old Pydantic model_dump()."""
        from dataclasses import asdict

        result: dict[str, Any] = {}
        if self.table_rules:
            result["table_rules"] = {name: asdict(rule) for name, rule in self.table_rules.items()}
        result["transition"] = asdict(self.transition)
        return result


@dataclass
class HierarchyLevel:
    level: str = ""
    table: str = ""
    grain: list[str] = field(default_factory=list)
    source_table: str | None = None
    exclude_metrics: list[str] = field(default_factory=list)


@dataclass
class HierarchyConfig:
    axis: str = ""
    levels: list[HierarchyLevel] = field(default_factory=list)


@dataclass
class MartConfig:
    tables: list[MartTableConfig] = field(default_factory=list)
    required_tables: list[str] = field(default_factory=list)
    hierarchy: HierarchyConfig | None = None
    validate: MartValidateConfig | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @staticmethod
    def from_dict(d: dict | None) -> MartConfig:
        if d is None:
            return MartConfig()
        if not isinstance(d, dict):
            raise ValueError("mart must be a mapping")
        if not d:
            return MartConfig()
        tables_raw = d.get("tables")
        if tables_raw is None:
            tables_raw = []
        if not isinstance(tables_raw, list):
            raise ValueError("mart.tables must be a list")
        tables: list[MartTableConfig] = []
        for index, table in enumerate(tables_raw):
            if not isinstance(table, dict):
                raise ValueError(f"mart.tables[{index}] must be a mapping")
            tables.append(MartTableConfig.from_dict(table))
        req = ensure_str_list(d.get("required_tables", []), "mart.required_tables")
        if not req and tables:
            req = [t.name for t in tables]
        hierarchy_raw = d.get("hierarchy")
        hierarchy = None
        if hierarchy_raw and isinstance(hierarchy_raw, dict):
            levels = [
                HierarchyLevel(**lvl)
                for lvl in (hierarchy_raw.get("levels") or [])
                if isinstance(lvl, dict)
            ]
            hierarchy = HierarchyConfig(axis=hierarchy_raw.get("axis", ""), levels=levels)
        validate = MartValidateConfig.from_dict(d.get("validate"))
        known = {"tables", "required_tables", "hierarchy", "validate"}
        extra = {k: v for k, v in d.items() if k not in known}
        return MartConfig(
            tables=tables,
            required_tables=req,
            hierarchy=hierarchy,
            validate=validate,
            extra=extra,
        )


@dataclass
class RawSourceConfig:
    name: str | None = None
    type: str = "http_file"
    year: int | None = None
    args: dict = field(default_factory=dict)
    primary: bool = False
    # Sorgente opzionale: se il download fallisce il run prosegue (es. pacchetto
    # annuale che non esiste per l'anno corrente, coperto da un'altra sorgente).
    optional: bool = False
    inject_column: dict[str, str] | None = None
    # Client config (flattened from old client: {})
    timeout: int | None = None
    retries: int | None = None
    user_agent: str | None = None
    headers: dict[str, str] | None = None
    force_proxy: bool | None = None
    # Per-source extractor override (es. unzip_first_csv per ZIP raw)
    extractor: dict | None = None
    # Fetch incrementale append-only (stream): {key_expr, key_column, key_literal}
    incremental: dict | None = None
    # Fingerprint fonte prima del download: None (default) | "probe"
    freshness: str | None = None
    # Dichiarazione dello scopo (solo type: script)
    purpose: str | None = None
    reason: str | None = None

    @staticmethod
    def from_dict(d: dict, field_name: str = "raw.sources[]") -> RawSourceConfig:
        reject_unknown_keys(
            d,
            {
                "name",
                "type",
                "year",
                "args",
                "primary",
                "optional",
                "inject_column",
                "client",
                "extractor",
                "incremental",
                "freshness",
                "purpose",
                "reason",
            },
            field_name,
        )
        client = d.get("client") or {}
        if isinstance(client, dict):
            reject_unknown_keys(
                client,
                {"timeout", "retries", "user_agent", "headers", "force_proxy"},
                f"{field_name}.client",
            )
        else:
            raise ValueError(f"{field_name}.client must be a mapping")
        headers = client.get("headers")
        if headers is not None and (
            not isinstance(headers, dict)
            or not all(isinstance(k, str) and isinstance(v, str) for k, v in headers.items())
        ):
            raise ValueError(f"{field_name}.client.headers must be a mapping of string to string")
        args = d.get("args", {})
        raw_incremental = d.get("incremental")
        incremental: dict | None = None
        if raw_incremental is not None:
            if not isinstance(raw_incremental, dict):
                raise ValueError(f"{field_name}.incremental must be a mapping")
            _validate_incremental(raw_incremental, args, field_name)
            incremental = raw_incremental
        stype = str(d.get("type", "http_file"))
        if stype in {"local_file", "script"} and client.get("headers"):
            raise ValueError(
                f"{field_name}.client.headers non è applicabile a type={stype}: "
                "la fonte non fa richieste HTTP"
            )
        force_proxy = None
        if "force_proxy" in client and client.get("force_proxy") is not None:
            if stype != "ckan":
                raise ValueError(
                    f"{field_name}.client.force_proxy è supportato solo da type=ckan "
                    f"(ricevuto type={stype})"
                )
            force_proxy = parse_bool(client.get("force_proxy"), f"{field_name}.client.force_proxy")
        purpose = d.get("purpose")
        reason = d.get("reason")
        if stype == "script":
            _validate_script_args(args, field_name)
        _validate_script_meta(purpose, reason, field_name, stype)
        freshness = _validate_freshness(d.get("freshness"), stype, field_name)
        year_value = d.get("year")
        if year_value is not None:
            if isinstance(year_value, bool) or not (
                isinstance(year_value, int)
                or (isinstance(year_value, str) and year_value.strip().isdigit())
            ):
                raise ValueError(f"{field_name}.year must be an integer (got {year_value!r})")
            year_value = int(year_value)
        return RawSourceConfig(
            name=d.get("name"),
            type=stype,
            year=year_value,
            args=args,
            primary=parse_bool(d.get("primary", False), "raw.sources[].primary"),
            optional=parse_bool(d.get("optional", False), "raw.sources[].optional"),
            inject_column=d.get("inject_column"),
            timeout=client.get("timeout") if isinstance(client, dict) else None,
            retries=client.get("retries") if isinstance(client, dict) else None,
            user_agent=client.get("user_agent") if isinstance(client, dict) else None,
            headers=client.get("headers") if isinstance(client, dict) else None,
            force_proxy=force_proxy,
            extractor=d.get("extractor") if isinstance(d.get("extractor"), dict) else None,
            incremental=incremental,
            freshness=freshness,
            purpose=purpose,
            reason=reason,
        )

    def to_dict(self) -> dict[str, Any]:
        """Replacement for old Pydantic model_dump().

        Ricostruisce il blocco ``client`` annidato (timeout/retries/user_agent/
        headers) invece di appiattirlo a livello source — così i plugin che
        leggono ``source.get("client")`` vedono il client del dataset.yml.
        """
        result: dict[str, Any] = {
            "name": self.name,
            "type": self.type,
            "args": self.args,
        }
        if self.year is not None:
            result["year"] = self.year
        if self.primary:
            result["primary"] = True
        if self.optional:
            result["optional"] = True
        if self.inject_column is not None:
            result["inject_column"] = self.inject_column
        client = {
            k: v
            for k, v in (
                ("timeout", self.timeout),
                ("retries", self.retries),
                ("user_agent", self.user_agent),
                ("headers", self.headers),
                ("force_proxy", self.force_proxy),
            )
            if v is not None
        }
        if client:
            result["client"] = client
        if self.extractor is not None:
            result["extractor"] = self.extractor
        if self.incremental is not None:
            result["incremental"] = self.incremental
        if self.freshness is not None:
            result["freshness"] = self.freshness
        if self.purpose is not None:
            result["purpose"] = self.purpose
        if self.reason is not None:
            result["reason"] = self.reason
        return result


@dataclass
class RawConfig:
    sources: list[RawSourceConfig] = field(default_factory=list)
    output_policy: str = "versioned"
    extractor: dict | None = None
    # Compose senza RAW: gli input sono i `support` (artefatti già pubblicati)
    # e il CLEAN non legge `raw_input`. Esplicito, non inferito da
    # `raw.sources` vuoto: un dataset con raw dimenticato deve continuare a
    # fallire, non essere saltato in silenzio.
    enabled: bool = True
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Replacement for old Pydantic model_dump().

        I source sono dumpati col loro ``to_dict()`` (che ricostruisce il blocco
        ``client`` annidato), non con ``asdict`` che li appiattisce.
        """
        result: dict[str, Any] = {
            "sources": [s.to_dict() for s in self.sources],
            "enabled": self.enabled,
        }
        if self.output_policy != "versioned":
            result["output_policy"] = self.output_policy
        if self.extractor is not None:
            result["extractor"] = self.extractor
        return result

    @staticmethod
    def from_dict(d: dict | None) -> RawConfig:
        if d is None:
            return RawConfig()
        if not isinstance(d, dict):
            raise ValueError("raw must be a mapping")
        if not d:
            return RawConfig()
        sources_raw = d.get("sources")
        if sources_raw is None:
            sources_raw = []
        if not isinstance(sources_raw, list):
            raise ValueError("raw.sources must be a list")
        sources: list[RawSourceConfig] = []
        for i, source in enumerate(sources_raw):
            if not isinstance(source, dict):
                raise ValueError(f"raw.sources[{i}] must be a mapping")
            sources.append(RawSourceConfig.from_dict(source, f"raw.sources[{i}]"))
        known = {"sources", "output_policy", "extractor", "enabled"}
        extra = {k: v for k, v in d.items() if k not in known}
        enabled = parse_bool(d.get("enabled", True), "raw.enabled")
        output_policy = d.get("output_policy", "versioned")
        extractor = d.get("extractor")
        if not enabled and sources:
            raise ValueError(
                "raw.enabled=false e raw.sources presente: un compose senza RAW "
                "dichiara gli input in `support:`, non in `raw.sources`."
            )
        if not enabled and (output_policy != "versioned" or extractor is not None):
            raise ValueError(
                "raw.enabled=false: raw.output_policy/raw.extractor non hanno effetto "
                "senza un layer RAW. Rimuovili dal dataset.yml."
            )
        return RawConfig(
            sources=sources,
            output_policy=output_policy,
            extractor=extractor,
            enabled=enabled,
            extra=extra,
        )


# ---------------------------------------------------------------------------
# PipelineConfig — the unified config object
# ---------------------------------------------------------------------------


@dataclass
class PipelineConfig:
    """Unified pipeline configuration loaded from dataset.yml."""

    root: Path = Path(".")
    base_dir: Path = Path(".")
    root_source: str = "dataset"

    # Dataset identity
    dataset: str = ""
    source_id: str | None = None
    years: list[int] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    category: str | None = None

    # Pipeline sections
    raw: RawConfig = field(default_factory=RawConfig)
    clean: CleanConfig = field(default_factory=CleanConfig)
    mart: MartConfig = field(default_factory=MartConfig)
    support: list[dict] = field(default_factory=list)

    # DuckDB engine settings (blocco ``duckdb:`` opzionale nel dataset.yml)
    duckdb: DuckDBConfig | None = field(default_factory=DuckDBConfig)

    # Global settings
    validation: dict = field(default_factory=lambda: {"fail_on_error": True, "mode": "strict"})
    output: dict = field(default_factory=lambda: {"artifacts": "standard"})

    def __post_init__(self) -> None:
        # Ensure validation and output support both dict and dot access
        if isinstance(self.validation, dict):
            validation_defaults = {"fail_on_error": True, "mode": "strict"}
            validation_defaults.update(self.validation)
            self.validation = _dict2ns(validation_defaults)
        if isinstance(self.output, dict):
            output_defaults = {"artifacts": "standard"}
            output_defaults.update(self.output)
            self.output = _dict2ns(output_defaults)

    def resolve(self, rel_path: str | Path) -> Path:
        p = Path(rel_path)
        if p.is_absolute():
            return p
        return (self.base_dir / p).resolve()

    @property
    def is_mart_only(self) -> bool:
        """``True`` se il dataset ha solo configurazione MART (no CLEAN SQL)."""
        return not bool(self.clean.sql)

    @property
    def raw_disabled(self) -> bool:
        """``True`` se il dataset dichiara ``raw.enabled: false`` (compose).

        Il RAW non fa parte del piano: gli input sono i `support` e il CLEAN
        non legge `raw_input`.
        """
        return not self.raw.enabled

    @property
    def has_multi_year_mart(self) -> bool:
        """``True`` se una tabella MART ha years espliciti (multi-year)."""
        return any(t.years for t in self.mart.tables)

    @property
    def has_single_year_mart(self) -> bool:
        """``True`` se una tabella MART non ha years (per-year) o c'è hierarchy."""
        has_single_year = any(not t.years for t in self.mart.tables)
        has_hierarchy = self.mart.hierarchy is not None
        return has_single_year or has_hierarchy


# Backward compat alias
ToolkitConfig = PipelineConfig


# ---------------------------------------------------------------------------
# ensure_dict — convert config sections to plain dicts for runner layers
# ---------------------------------------------------------------------------


def ensure_dict(cfg: Any) -> Any:
    """Convert a config section to a plain dict for runner layers.

    Handles dataclasses, dicts, and lists.

    Nota: per le dataclass i campi a ``None`` vengono esclusi
    (``{k: v ... if v is not None}``). I consumer devono usare
    ``.get()``, non ``in``/``.keys()``.
    """
    if hasattr(cfg, "to_dict"):
        return cfg.to_dict()
    if hasattr(cfg, "__dataclass_fields__"):
        return {k: v for k, v in asdict(cfg).items() if v is not None}
    if isinstance(cfg, list):
        return [ensure_dict(item) for item in cfg]
    if isinstance(cfg, dict):
        return cfg
    return cfg


# ---------------------------------------------------------------------------
# Path normalization
# ---------------------------------------------------------------------------


_PATH_KEYS = {"sql", "config", "path"}


def _normalize_paths(data: dict, base_dir: Path) -> None:
    """Convert relative paths in config sections to absolute.

    Mutates data in-place. This matches the old config_models path normalization.
    """
    for section in ("raw", "clean", "mart"):
        section_data = data.get(section)
        if isinstance(section_data, dict):
            _normalize_section_paths(section_data, base_dir)
    support = data.get("support")
    if support is None and isinstance(data.get("dataset"), dict):
        support = data["dataset"].get("support")
    if isinstance(support, list):
        for item in support:
            if isinstance(item, dict):
                if "config" in item:
                    val = item["config"]
                    if isinstance(val, str):
                        p = Path(val)
                        if not p.is_absolute():
                            item["config"] = (base_dir / p).resolve()
                # ADR-005: path del support file normalizzato sul root candidate.
                # Solo type:file — external usa 'path' come percorso relativo
                # al repo GitHub (repo+path), non un path locale.
                if "path" in item and str(item.get("type") or "file") == "file":
                    val = item["path"]
                    if isinstance(val, str):
                        p = Path(val)
                        if not p.is_absolute():
                            item["path"] = str((base_dir / p).resolve())


def _normalize_section_paths(section: dict, base_dir: Path) -> None:
    """Normalize paths in a section dict (raw, clean, or mart).

    Handles nested structures: plain values, lists of dicts, nested dicts.
    Normalized paths are stored as Path objects (matching old Pydantic behavior).
    """
    for key, value in list(section.items()):
        if isinstance(value, str) and key in _PATH_KEYS:
            p = Path(value)
            if not p.is_absolute():
                section[key] = (base_dir / p).resolve()
        elif isinstance(value, list):
            for item in value:
                if isinstance(item, dict):
                    _normalize_section_paths(item, base_dir)
        elif isinstance(value, dict):
            _normalize_section_paths(value, base_dir)


# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------


class ConfigLoadResult(NamedTuple):
    """Risultato del caricamento canonico: cfg + ConfigReport dallo stesso parse."""

    cfg: PipelineConfig | None
    report: dict[str, Any]
    data: dict[str, Any] | None
    config_path: Path | None
    dataset_name: str | None
    root: Path | None


def _support_block(data: dict[str, Any], dataset_block: Any) -> Any:
    if "support" in data and data.get("support") is not None:
        return data.get("support")
    if isinstance(dataset_block, dict) and "support" in dataset_block:
        return dataset_block.get("support")
    return []


def _resolve_root_config(
    data: dict[str, Any],
    base_dir: Path,
    root_override: str | Path | None,
    repo_root: str | Path | None,
) -> tuple[Path, str]:
    """Risolve root e root_source (stessa semantica storica di load_config)."""
    root_raw = data.get("root")
    if root_raw:
        root = Path(str(root_raw))
        if not root.is_absolute():
            root = (base_dir / root).resolve()
        root_source = "yml"
    else:
        env_root = os.environ.get("DCL_ROOT")
        tool_outdir = os.environ.get("TOOLKIT_OUTDIR")
        if env_root:
            root = Path(env_root).resolve()
            root_source = "env:DCL_ROOT"
        elif tool_outdir:
            root = Path(tool_outdir).resolve()
            root_source = "env:TOOLKIT_OUTDIR"
        else:
            root = base_dir
            root_source = "base_dir_fallback"

    if root_override:
        root = Path(root_override).expanduser().resolve()
        root_source = "--root"

    if repo_root is not None:
        repo_root_path = Path(repo_root).expanduser().resolve()
        if not repo_root_path.is_dir():
            raise ValueError(f"repo_root does not exist or is not a directory: {repo_root_path}")
        try:
            root.relative_to(repo_root_path)
        except ValueError:
            raise ValueError(
                f"Resolved root {root} is not within repo_root {repo_root_path}"
            ) from None
    return root, root_source


def _build_pipeline_config(
    data: dict[str, Any],
    base_dir: Path,
    root: Path,
    root_source: str,
) -> PipelineConfig:
    """Costruisce PipelineConfig dai dati già validati (nessuna rilettura)."""
    # Path normalization: convert relative paths in raw/clean/mart/support to absolute
    _normalize_paths(data, base_dir)

    dataset_block = data["dataset"]
    support = _support_block(data, dataset_block)
    if not isinstance(support, list):
        support = []

    # `support_cache` (default false) = materializza gli external in
    # out/data/support/ e riusali finché la fonte non cambia. Un'entry può
    # override con `materialize: true|false`.
    support_cache_default = parse_bool(data.get("support_cache", False), "support_cache")
    for index, entry in enumerate(support):
        if not isinstance(entry, dict):
            continue
        stype = str(entry.get("type") or "dataset")
        if stype == "external":
            if "materialize" in entry:
                entry["materialize"] = parse_bool(
                    entry["materialize"], f"support[{index}].materialize"
                )
            else:
                entry["materialize"] = support_cache_default

    # Convert support entries to dict-like objects with attribute access
    support_objects = [_dict2ns(s) if isinstance(s, dict) else s for s in support]

    raw_cfg = RawConfig.from_dict(data.get("raw"))
    clean_cfg = CleanConfig.from_dict(data.get("clean"))
    return PipelineConfig(
        root=root,
        base_dir=base_dir,
        root_source=root_source,
        dataset=dataset_block["name"],
        source_id=dataset_block.get("source_id"),
        years=[int(y) for y in dataset_block["years"]],
        tags=ensure_str_list(dataset_block.get("tags", []), "dataset.tags"),
        category=dataset_block.get("category"),
        raw=raw_cfg,
        clean=clean_cfg,
        mart=MartConfig.from_dict(data.get("mart")),
        support=support_objects,
        duckdb=DuckDBConfig.from_dict(data.get("duckdb")),
        validation=data.get("validation", {"fail_on_error": True, "mode": "strict"}),
        output=data.get("output", {"artifacts": "standard"}),
    )


def load_config_with_report(
    path: str | Path | None = None,
    *,
    repo_root: str | Path | None = None,
    root_override: str | Path | None = None,
) -> ConfigLoadResult:
    """Parsa una volta, valida (ConfigReport) e carica la stessa snapshot."""
    from toolkit.core.dataset_loader import parse_and_validate_config

    resolved, data, report = parse_and_validate_config(path)
    if resolved is None or not isinstance(data, dict):
        return ConfigLoadResult(
            cfg=None,
            report=report,
            data=None,
            config_path=resolved,
            dataset_name=report.get("slug") or "?",
            root=None,
        )

    base_dir = resolved.parent.resolve()
    dataset_block = data.get("dataset")
    dataset_name: str | None = None
    if isinstance(dataset_block, dict):
        raw_name = dataset_block.get("name")
        if isinstance(raw_name, str) and raw_name:
            dataset_name = raw_name
    root, root_source = _resolve_root_config(data, base_dir, root_override, repo_root)
    if not report["ok"]:
        return ConfigLoadResult(
            cfg=None,
            report=report,
            data=data,
            config_path=resolved,
            dataset_name=dataset_name or report.get("slug") or "?",
            root=root,
        )

    cfg = _build_pipeline_config(data, base_dir, root, root_source)
    return ConfigLoadResult(
        cfg=cfg,
        report=report,
        data=data,
        config_path=resolved,
        dataset_name=dataset_name or cfg.dataset,
        root=root,
    )


def load_config(
    path: str | Path | None = None,
    *,
    repo_root: str | Path | None = None,
    root_override: str | Path | None = None,
) -> PipelineConfig:
    """Load and normalize toolkit config from dataset.yml.

    Returns a PipelineConfig dataclass with all fields populated.

    Args:
        path: Path to dataset.yml. Può essere:
            - Un path esplicito (``-c dataset.yml``)
            - Uno slug risolto automaticamente
            - ``None``: auto-detect da CWD o risalita directory
        repo_root: Optional guardrail to enforce root stays within repo
        root_override: Optional override for output root
    """
    result = load_config_with_report(
        path,
        repo_root=repo_root,
        root_override=root_override,
    )
    if result.cfg is not None:
        return result.cfg

    errors = result.report.get("errors", [])
    if any(
        isinstance(issue, dict) and issue.get("code") == "parse.config_not_found"
        for issue in errors
    ):
        message = next(
            (
                str(issue.get("message", issue))
                for issue in errors
                if isinstance(issue, dict) and issue.get("code") == "parse.config_not_found"
            ),
            "dataset.yml non trovato",
        )
        raise FileNotFoundError(message)
    message = "; ".join(
        str(issue.get("message", issue)) if isinstance(issue, dict) else str(issue)
        for issue in errors
    )
    raise ValueError(message or "Config non valida")
