"""Delimiter and decimal sniffing utilities for CSV profiling."""

from __future__ import annotations

import csv
import re

COMMON_DELIMS = [";", ",", "\t", "|"]


def _split_line_fields(line: str, delim: str) -> list[str]:
    """Campi di una riga CSV, quote-aware. Fallback naive se csv.reader fallisce."""
    try:
        row = next(csv.reader([line], delimiter=delim), [])
    except csv.Error:
        return line.split(delim)
    return row


def count_delimited_fields(line: str, delim: str | None) -> int:
    """Numero di campi di una riga CSV, ignorando i delim dentro le virgolette."""
    if not delim:
        return 1
    return len(_split_line_fields(line, delim))


def sniff_delim(sample_text: str) -> str | None:
    lines = [ln for ln in sample_text.splitlines() if ln.strip()][:25]
    if not lines:
        return None
    scores = {}
    for d in COMMON_DELIMS:
        counts = [len(_split_line_fields(ln, d)) - 1 for ln in lines]
        non_zero = [c for c in counts if c > 0]
        if not non_zero:
            continue
        variance = max(non_zero) - min(non_zero)
        scores[d] = (len(non_zero), -variance, sum(non_zero))
    if not scores:
        return None
    return sorted(scores.items(), key=lambda kv: (kv[1][0], kv[1][1], kv[1][2]), reverse=True)[0][0]


def sniff_decimal(sample_text: str, delim: str | None = None) -> str | None:
    if delim is None:
        # Legacy (senza delim): conteggio regex su tutto il chunk.
        chunk = sample_text[:200_000]
        comma_dec = len(re.findall(r"\d+,\d{1,3}\b", chunk))
        dot_dec = len(re.findall(r"\d+\.\d{1,3}\b", chunk))
        if comma_dec == 0 and dot_dec == 0:
            return None
        return "," if comma_dec >= dot_dec else "."

    # Field-aware: ragiona sui campi separati dal delim del CSV. La virgola che
    # separa due colonne (es. "2008,88") NON è un separatore decimale — senza
    # delim produce falsi positivi quando i valori numerici hanno <=3 cifre.
    # I campi sono letti con csv.reader: un delim dentro le virgolette non
    # spezza il campo.
    chunk = sample_text[:200_000]
    comma_dec = 0
    dot_dec = 0
    for line in chunk.splitlines():
        fields = [f.strip() for f in _split_line_fields(line, delim)]
        for field in fields:
            if re.fullmatch(r"\d+,\d{1,2}", field):
                # "88,5" — virgola decimale semplice (es. delim ';')
                comma_dec += 1
            elif re.fullmatch(r"\d+\.\d{1,3}", field):
                # "88.5" / "21900.0" — punto decimale semplice
                dot_dec += 1
            elif re.fullmatch(r"\d+\.\d{3},\d{1,2}", field):
                # "1.234,56" — numero italiano completo (delim ';': la virgola
                # decimale resta interna al campo)
                comma_dec += 1
        # Coppie adiacenti in formato italiano "1.234" + "56" (mille-separatore
        # col punto + decimali con virgola) quando il delim è la virgola.
        for i in range(len(fields) - 1):
            if re.fullmatch(r"\d+\.\d{3}", fields[i]) and re.fullmatch(r"\d{1,2}", fields[i + 1]):
                comma_dec += 1
    if comma_dec == 0 and dot_dec == 0:
        return None
    return "," if comma_dec >= dot_dec else "."


def suggest_skip(sample_text: str, delim: str | None) -> int:
    if not delim:
        return 0
    lines = [ln for ln in sample_text.splitlines() if ln.strip()][:5]
    if len(lines) < 2:
        return 0
    first_count = count_delimited_fields(lines[0], delim) - 1
    second_count = count_delimited_fields(lines[1], delim) - 1
    if first_count == 0 and second_count > 0:
        return 1
    if first_count < second_count and first_count <= 1 and second_count >= 3:
        return 1
    return 0
