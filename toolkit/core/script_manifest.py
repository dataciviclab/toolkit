"""Helper per gli script sorgente: scrittura del manifest di provenienza.

Il toolkit esporta ``TOOLKIT_SCRIPT_MANIFEST`` nel subprocess di ``type: script``.
Lo script puo' chiamare :func:`write_script_manifest` per dichiarare input
esterni, righe output/trasformazioni e file di codice; senza la variabile
(esecuzione locale fuori dal toolkit) la chiamata e' un no-op.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

MANIFEST_ENV = "TOOLKIT_SCRIPT_MANIFEST"


def write_script_manifest(
    *,
    inputs: Iterable[Mapping[str, Any]] = (),
    output_rows: int | None = None,
    transformations: Iterable[Mapping[str, Any]] = (),
    source_files: Iterable[str] = (),
    warnings: Iterable[str] = (),
) -> Path | None:
    """Scrive il manifest JSON nel path indicato da ``TOOLKIT_SCRIPT_MANIFEST``.

    Returns:
        Path scritto, oppure ``None`` se la variabile non e' impostata.
    """
    raw_path = os.environ.get(MANIFEST_ENV)
    if not raw_path:
        return None
    payload = {
        "inputs": [dict(item) for item in inputs],
        "output_rows": output_rows,
        "transformations": [dict(item) for item in transformations],
        "source_files": list(source_files),
        "warnings": list(warnings),
    }
    path = Path(raw_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return path
