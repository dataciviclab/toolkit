"""Catena di provenienza ricostruita dai sidecar pubblicati.

Protegge le regole che rendono la catena utile: il ponte run_id, l'integrità
mart→clean per sha256, e soprattutto il fatto che un buco sia **dichiarato**
invece di produrre una catena apparentemente completa.
"""

from __future__ import annotations

import pytest

from toolkit.domain.provenance import (
    FULL,
    PARTIAL,
    UNKNOWN,
    build_chain,
    parent_slug_from_clean,
)

pytestmark = pytest.mark.pure_unit

SHA_OUT = "9cd7bbc43cae63b8c999718fc339fa8968471cafad224dbd517d1f6e1859f3a3"
SHA_RAW = "8c43a1603fe949129c5fe70a1740bf4d153a853ad0959b426cced2ed61c88ce9"
SHA_CLEAN_IN = "10c6bc70c207d0897097191a2894ac330c54ea6c908b729523d7e71a1b008af2"
SHA_MART_OUT = "4d976cca475449bd19f76d23eec3571e9ae7de54dba098274551bc58332a6b74"


def _clean_meta(run_id: str | None = "20260605T210856Z_d89e2244"):
    meta = {
        "layer": "clean",
        "dataset": "bdap_lea",
        "year": 2022,
        "config_hash": "2aed7aeb71c0805ec77aa57161cb248e749739d96b38c8286442f695eb75bb10",
        "toolkit_version": "1.53.0",
        "sql_rendered": "_run/clean_rendered.sql",
        "inputs": [{"file": "bdap_lea_2022.csv", "sha256": SHA_RAW, "bytes": 7606530}],
        "outputs": [{"file": "bdap_lea_2022_clean.parquet", "sha256": SHA_OUT, "bytes": 933937}],
    }
    if run_id:
        meta["run_id"] = run_id
    return meta


def _run(run_id="20260605T210856Z_d89e2244", source_urls=("https://salute.gov.it/lea",)):
    return {
        "run_id": run_id,
        "started_at": "2026-06-05T21:08:56Z",
        "status": "SUCCESS",
        "source_urls": list(source_urls),
        "toolkit_version": "1.53.0",
    }


# ---------------------------------------------------------------------------
# completezza
# ---------------------------------------------------------------------------


def test_catena_completa_quando_tutto_c_e():
    chain = build_chain(
        slug="bdap_lea", layer="clean", year=2022, metadata=_clean_meta(), pipeline_run=_run()
    )
    assert chain.completeness == FULL
    assert chain.missing == ()
    assert chain.run_id == "20260605T210856Z_d89e2244"
    assert chain.source_urls == ("https://salute.gov.it/lea",)
    assert chain.config_hash.startswith("2aed7aeb")


def test_senza_metadata_la_catena_e_sconosciuta_non_meta_completa():
    chain = build_chain(slug="bdap_lea", layer="clean", year=2022, metadata=None)
    assert chain.completeness == UNKNOWN
    assert any("metadata.json" in item for item in chain.missing)


def test_metadata_senza_run_id_e_parziale_e_lo_dichiara():
    """Il caso reale bdap_lea/2022: sidecar presente, ponte assente."""
    chain = build_chain(
        slug="bdap_lea",
        layer="clean",
        year=2022,
        metadata=_clean_meta(run_id=None),
        pipeline_run=_run(),
    )
    assert chain.completeness == PARTIAL
    assert any("run_id in metadata.json" in item for item in chain.missing)


def test_run_id_incoerente_tra_i_due_sidecar_e_parziale():
    chain = build_chain(
        slug="bdap_lea",
        layer="clean",
        year=2022,
        metadata=_clean_meta(run_id="20261109T160400Z_aaaaaaaa"),
        pipeline_run=_run(),
    )
    assert chain.completeness == PARTIAL
    assert any("incoerente" in item for item in chain.missing)


def test_pipeline_run_assente_e_parziale_senza_origin():
    """Senza run record e senza origin negli input, la fonte non è nota."""
    chain = build_chain(
        slug="bdap_lea", layer="clean", year=2022, metadata=_clean_meta(), pipeline_run=None
    )
    assert chain.completeness == PARTIAL
    assert any("source_urls" in item for item in chain.missing)


def test_origin_negli_input_chiude_la_catena_senza_run_record():
    """Il caso dei repo correnti: niente pipeline_run.json pubblicato.

    Se l'URL della fonte viaggia negli input, la catena è completa lo stesso.
    """
    meta = _clean_meta(run_id="20261202T000000Z_bbbbbbbb")
    meta["inputs"] = [
        {
            "file": "bdap_lea_2022.csv",
            "sha256": SHA_RAW,
            "bytes": 7606530,
            "origin": "https://esempio.gov.it/lea.csv",
        }
    ]
    chain = build_chain(slug="bdap_lea", layer="clean", year=2022, metadata=meta, pipeline_run=None)
    assert chain.completeness == FULL
    assert chain.source_urls == ("https://esempio.gov.it/lea.csv",)


def test_source_urls_unisce_origin_e_run_record_senza_duplicati():
    meta = _clean_meta()
    meta["inputs"] = [
        {"file": "a.csv", "sha256": SHA_RAW, "origin": "https://esempio.gov.it/a.csv"}
    ]
    chain = build_chain(
        slug="bdap_lea",
        layer="clean",
        year=2022,
        metadata=meta,
        pipeline_run=_run(
            source_urls=("https://esempio.gov.it/a.csv", "https://esempio.gov.it/b.csv")
        ),
    )
    assert chain.source_urls == (
        "https://esempio.gov.it/a.csv",
        "https://esempio.gov.it/b.csv",
    )


def test_run_record_non_collegato_non_attribuisce_la_sua_fonte():
    """Un pipeline_run legacy senza run_id nei metadati è di un altro run.

    Caso reale farmacie/2026: metadata 1.53.0 (input FRM_FARMA_5_20261125.csv),
    pipeline_run 1.38.0 (source_urls su FRM_FARMA_5_20260617.csv). Mostrare
    quell'URL come fonte dell'artefatto sarebbe falso.
    """
    chain = build_chain(
        slug="farmacie",
        layer="clean",
        year=2026,
        metadata=_clean_meta(run_id=None),
        pipeline_run=_run(source_urls=("https://esempio.gov.it/vecchio.csv",)),
    )
    assert chain.source_urls == ()
    assert chain.completeness == PARTIAL
    assert any("run_id in metadata.json" in item for item in chain.missing)


def test_run_record_collegato_contribuisce_la_fonte():
    meta = _clean_meta(run_id="20260605T210856Z_d89e2244")
    chain = build_chain(
        slug="farmacie",
        layer="clean",
        year=2026,
        metadata=meta,
        pipeline_run=_run(source_urls=("https://esempio.gov.it/fonte.csv",)),
    )
    assert chain.source_urls == ("https://esempio.gov.it/fonte.csv",)


def test_source_urls_vuoti_sono_un_buco():
    chain = build_chain(
        slug="bdap_lea",
        layer="clean",
        year=2022,
        metadata=_clean_meta(),
        pipeline_run=_run(source_urls=()),
    )
    assert chain.completeness == PARTIAL
    assert any("source_urls" in item for item in chain.missing)


def test_input_esterno_senza_sha_dichiara_l_integrita_non_verificata():
    """Un support external è un URL: non c'è un contenuto locale da hashare."""
    meta = _clean_meta()
    meta["inputs"] = [
        {
            "file": "src_esterno",
            "origin": "https://storage.googleapis.com/dataciviclab-clean/x/2024/x.parquet",
        }
    ]
    chain = build_chain(slug="ds", layer="clean", year=2024, metadata=meta, pipeline_run=_run())
    assert chain.completeness == PARTIAL
    assert any("input esterni" in item and "non verificata" in item for item in chain.missing)


def test_input_senza_sha256_e_un_buco():
    meta = _clean_meta()
    meta["inputs"] = [{"file": "x.csv"}]
    chain = build_chain(slug="ds", layer="clean", year=2022, metadata=meta, pipeline_run=_run())
    assert chain.completeness == PARTIAL
    assert any("sha256" in item and "input" in item for item in chain.missing)


# ---------------------------------------------------------------------------
# ponte mart -> clean
# ---------------------------------------------------------------------------


def _mart_meta():
    return {
        "layer": "mart",
        "dataset": "ispra_rs_export",
        "year": 2024,
        "config_hash": "cfg-mart",
        "toolkit_version": "1.53.0",
        "inputs": [
            {"file": "ispra_rs_export_2024_clean.parquet", "sha256": SHA_CLEAN_IN, "bytes": 3021}
        ],
        "outputs": [{"file": "mart_import.parquet", "sha256": SHA_MART_OUT, "bytes": 3496}],
    }


def _clean_parent(output_sha: str):
    return build_chain(
        slug="ispra_rs_export",
        layer="clean",
        year=2024,
        metadata={
            "config_hash": "cfg-clean",
            "run_id": "r1",
            "inputs": [{"file": "raw.csv", "sha256": SHA_RAW}],
            "outputs": [{"file": "ispra_rs_export_2024_clean.parquet", "sha256": output_sha}],
        },
        pipeline_run=_run(run_id="r1"),
    )


def test_ponte_mart_clean_verificato_per_sha256():
    chain = build_chain(
        slug="ispra_rs_export",
        layer="mart",
        year=2024,
        metadata=_mart_meta(),
        pipeline_run=_run(),
        parent=_clean_parent(SHA_CLEAN_IN),
    )
    assert chain.parent_link_ok is True
    assert chain.parent is not None
    assert chain.parent.layer == "clean"


def test_ponte_mart_clean_con_sha256_divergente_rende_la_catena_parziale():
    chain = build_chain(
        slug="ispra_rs_export",
        layer="mart",
        year=2024,
        metadata=_mart_meta(),
        pipeline_run=_run(),
        parent=_clean_parent("f" * 64),
    )
    assert chain.parent_link_ok is False
    assert chain.completeness == PARTIAL
    assert any("clean dichiarato" in item for item in chain.missing)


# ---------------------------------------------------------------------------
# ciò che non seguiamo va dichiarato
# ---------------------------------------------------------------------------


def _mart_meta_linked() -> dict:
    meta = _mart_meta()
    meta["run_id"] = "20260605T210856Z_d89e2244"
    return meta


def test_mart_senza_parent_dichiara_il_clean_non_risolto():
    """Un mart nasce da un clean: se non lo seguiamo, non è `full`."""
    chain = build_chain(
        slug="ispra_rs_export",
        layer="mart",
        year=2024,
        metadata=_mart_meta_linked(),
        pipeline_run=_run(),
        parent=None,
    )
    assert chain.completeness == PARTIAL
    assert any("clean di origine non risolto" in item for item in chain.missing)


def test_mart_con_parent_risolto_resta_completo():
    chain = build_chain(
        slug="ispra_rs_export",
        layer="mart",
        year=2024,
        metadata=_mart_meta_linked(),
        pipeline_run=_run(),
        parent=_clean_parent(SHA_CLEAN_IN),
    )
    assert chain.completeness == FULL
    assert chain.missing == ()


def test_compose_multi_input_dichiara_che_segue_solo_il_primo():
    meta = _mart_meta_linked()
    meta["inputs"] = [
        {"file": "ispra_rs_export_2024_clean.parquet", "sha256": SHA_CLEAN_IN, "bytes": 3021},
        {"file": "altra_fonte_2024_clean.parquet", "sha256": "d" * 64, "bytes": 10},
    ]
    chain = build_chain(
        slug="ispra_rs_export",
        layer="mart",
        year=2024,
        metadata=meta,
        pipeline_run=_run(),
        parent=_clean_parent(SHA_CLEAN_IN),
    )
    assert chain.completeness == PARTIAL
    assert any("2 input clean" in item and "seguito solo" in item for item in chain.missing)


def test_mart_non_chiede_la_fonte_ai_propri_input():
    """Un mart legge parquet clean: la fonte è dell'anello a monte, non sua."""
    chain = build_chain(
        slug="ispra_rs_export",
        layer="mart",
        year=2024,
        metadata=_mart_meta_linked(),
        pipeline_run=None,
        parent=_clean_parent(SHA_CLEAN_IN),
    )
    assert chain.completeness == FULL
    assert chain.missing == ()


def test_mart_con_parent_parziale_non_e_completo():
    """La catena è completa solo se lo sono tutti gli anelli."""
    partial_parent = build_chain(
        slug="ispra_rs_export",
        layer="clean",
        year=2024,
        metadata={
            "config_hash": "cfg",
            "inputs": [{"file": "raw.csv", "sha256": SHA_RAW}],
            "outputs": [{"file": "ispra_rs_export_2024_clean.parquet", "sha256": SHA_CLEAN_IN}],
        },
        pipeline_run=None,
    )
    assert partial_parent.completeness == PARTIAL

    chain = build_chain(
        slug="ispra_rs_export",
        layer="mart",
        year=2024,
        metadata=_mart_meta_linked(),
        pipeline_run=None,
        parent=partial_parent,
    )
    assert chain.completeness == PARTIAL
    assert any("anello a monte incompleto" in item for item in chain.missing)


def test_mart_multi_anno_dichiara_gli_input_non_seguiti():
    """Il marcatore è il layer nel sidecar, non `year is None`."""
    meta = _mart_meta_linked()
    meta.pop("year", None)
    meta["layer"] = "mart_multi_year"
    meta["years"] = [2023, 2024]
    meta["inputs"] = [
        {"file": "ispra_rs_export_2023_clean.parquet", "sha256": "d" * 64},
        {"file": "ispra_rs_export_2024_clean.parquet", "sha256": SHA_CLEAN_IN},
    ]
    for year in (None, 2024):
        chain = build_chain(
            slug="ispra_rs_export", layer="mart", year=year, metadata=meta, pipeline_run=None
        )
        assert chain.completeness == PARTIAL
        assert any("mart multi-anno: 2 input clean non seguiti" == item for item in chain.missing)


def test_mart_con_input_non_clean_dichiara_il_limite():
    """`source_layer: mart`: gli input non sono clean, quindi non c'è parent."""
    meta = _mart_meta_linked()
    meta["inputs"] = [{"file": "altro_mart_2024.parquet", "sha256": "e" * 64}]
    chain = build_chain(
        slug="ispra_rs_export", layer="mart", year=2024, metadata=meta, pipeline_run=None
    )
    assert chain.completeness == PARTIAL
    assert any("non clean non seguiti" in item for item in chain.missing)


def test_mart_senza_input_clean_non_dichiara_nulla():
    """Mart senza clean a monte (es. da support): non c'è un padre da seguire."""
    meta = _mart_meta_linked()
    meta["inputs"] = []
    chain = build_chain(
        slug="ispra_rs_export", layer="mart", year=2024, metadata=meta, pipeline_run=_run()
    )
    assert chain.completeness == FULL
    assert chain.missing == ()


# ---------------------------------------------------------------------------
# slug del produttore
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("filename", "year", "expected"),
    [
        ("ispra_rs_export_2024_clean.parquet", 2024, "ispra_rs_export"),
        ("bdap_lea_2022_clean.parquet", 2022, "bdap_lea"),
        ("open_politica_v2_2019_clean.parquet", 2019, "open_politica_v2"),
        ("altro_2023.csv", 2023, None),
        ("_2024_clean.parquet", 2024, None),
        # anno dichiarato diverso da quello nel nome: non è un padre
        ("ispra_rs_export_2024_clean.parquet", 2023, None),
    ],
)
def test_parent_slug_dal_file_consumato(filename, year, expected):
    assert parent_slug_from_clean(filename, year) == expected
