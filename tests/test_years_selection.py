"""Selezione degli anni: valori espliciti e token ``latest`` (per-config)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from toolkit.domain.common import iter_selected_years

pytestmark = pytest.mark.contract


def _cfg(*years: int) -> SimpleNamespace:
    return SimpleNamespace(years=list(years))


def test_default_returns_all_configured_years() -> None:
    assert iter_selected_years(_cfg(2022, 2023)) == [2022, 2023]


def test_explicit_years_list_validated_against_config() -> None:
    assert iter_selected_years(_cfg(2022, 2023), years_arg="2023, 2022") == [2023, 2022]
    with pytest.raises(ValueError, match="not configured"):
        iter_selected_years(_cfg(2022, 2023), years_arg="2024")


def test_latest_selects_max_configured_year_per_config() -> None:
    assert iter_selected_years(_cfg(2022, 2023, 2020), years_arg="latest") == [2023]
    assert iter_selected_years(_cfg(13, 14, 19), years_arg=" latest ") == [19]


def test_latest_cannot_be_mixed_with_explicit_years() -> None:
    with pytest.raises(ValueError, match="not an integer year"):
        iter_selected_years(_cfg(2022, 2023), years_arg="latest,2022")


def test_year_arg_still_works() -> None:
    assert iter_selected_years(_cfg(2022, 2023), year_arg=2022) == [2022]
    with pytest.raises(ValueError, match="Use either --year or --years"):
        iter_selected_years(_cfg(2022, 2023), year_arg=2022, years_arg="latest")
