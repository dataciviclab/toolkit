"""Path contract GCS per gli artifact registry.

Wrapper di compatibilità che delega la derivazione delle ``location`` a
``lab_connectors.registry`` (``clean_location``/``mart_location``) e la
costruzione degli URL a ``lab_connectors.gcs.gs_url``.

Usage::

    from toolkit.registry.paths import PathContract

    contract = PathContract(prefix="eurostat", clean_layout="flat")
    url = contract.clean_parquet_url("gdp_nuts3", 2024)
    # → "gs://dataciviclab-clean/eurostat/gdp_nuts3/gdp_nuts3_2024_clean.parquet"
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from lab_connectors.gcs import gs_url
from lab_connectors.registry import (
    clean_location as _lc_clean_location,
    mart_location as _lc_mart_location,
    normalize_prefix,
)


@dataclass(frozen=True)
class PathContract:
    """Contratto di posizionamento GCS per un repo.

    Delega a ``lab_connectors.gcs.paths.gs_url`` per la costruzione URL,
    aggiungendo il toggle layout year/flat e le location dict.

    Args:
        prefix: Organizzazione nel bucket (es. ``"eurostat"``). Vuoto = root.
        clean_layout: ``"year"`` (default) o ``"flat"`` per il layer clean.
        mart_layout: ``"year"`` (default) o ``"flat"`` per il layer mart.
    """

    prefix: str = ""
    clean_layout: str = "year"
    mart_layout: str = "year"

    # ── Clean ──────────────────────────────────────────────────────────────

    def clean_parquet_url(self, slug: str, year: int) -> str:
        """URL gs:// del parquet clean per slug+anno."""
        pattern = "clean_parquet_flat" if self.clean_layout == "flat" else "clean_parquet"
        return gs_url(
            "clean",
            pattern,
            prefix=normalize_prefix(self.prefix),
            slug=slug,
            year=str(year),
        )

    def clean_location(self, slug: str, years: list[int]) -> dict[str, Any]:
        """Location per il clean_catalog, delegata a lab_connectors.registry."""
        location = _lc_clean_location(
            self.prefix,
            self.clean_layout,
            slug,
            {year: 0 for year in years},
        )
        if location is None:
            raise ValueError("clean_location richiede almeno un anno di partizione")
        return dict(location)

    # ── Mart ───────────────────────────────────────────────────────────────

    def mart_parquet_url(self, dataset: str, table: str, year: int | None = None) -> str:
        """URL gs:// del parquet mart per dataset+tabella."""
        prefix = normalize_prefix(self.prefix)
        if self.mart_layout == "flat" or year is None:
            return gs_url("mart", "mart_parquet_flat", prefix=prefix, slug=dataset, table=table)
        return gs_url(
            "mart",
            "mart_parquet",
            prefix=prefix,
            slug=dataset,
            year=str(year),
            table=table,
        )

    def mart_location(
        self,
        dataset: str,
        table: str,
        year: int | None = None,
        *,
        years: list[int] | None = None,
    ) -> dict[str, Any]:
        """Location per il mart_catalog, derivata da lab_connectors.registry."""
        if self.mart_layout == "flat" or year is None:
            layout = "flat"
            year_arg = None
        elif years and len(years) > 1:
            layout = "glob"
            year_arg = None
        else:
            layout = "year"
            year_arg = year
        return dict(_lc_mart_location(self.prefix, dataset, table, layout, year=year_arg))
