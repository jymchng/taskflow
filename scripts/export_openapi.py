#!/usr/bin/env python3
"""Export the web console OpenAPI document for the TypeScript client.

Run from the repository root with the ``web`` extra installed::

    python scripts/export_openapi.py   # writes web/openapi.json
    cd web && npm run generate:api     # writes src/api/schema.d.ts

The generated TypeScript types are committed, so this is only needed when the
API surface changes.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings


def main() -> Path:
    root = Path(__file__).resolve().parents[1]
    # A throwaway data directory: exporting the schema must not touch real state.
    with tempfile.TemporaryDirectory() as tmp:
        settings = Settings(data_dir=Path(tmp) / "data", scheduler_enabled=False)
        schema = create_app(settings).openapi()
    target = root / "web" / "openapi.json"
    target.write_text(json.dumps(schema, indent=2) + "\n", encoding="utf-8")
    return target


if __name__ == "__main__":
    print(f"wrote {main()}")
