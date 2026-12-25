"""Run the web console backend with uvicorn.

Usage::

    python -m taskflow.webadmin

Configuration comes from ``TASKFLOW_WEBADMIN_*`` environment variables (see
:mod:`taskflow.webadmin.settings`).
"""

from __future__ import annotations

from taskflow.webadmin import create_app
from taskflow.webadmin.auth import warn_if_open
from taskflow.webadmin.settings import Settings


def main() -> None:
    """Start the uvicorn server (requires the ``web`` extra)."""
    try:
        import uvicorn
    except ImportError as exc:  # pragma: no cover - depends on installed extras
        raise SystemExit(
            "uvicorn is not installed; install the web extra: pip install 'aiotaskflow[web]'"
        ) from exc
    settings = Settings.from_env()
    warn_if_open(settings.host, settings.api_token)
    app = create_app(settings)
    uvicorn.run(app, host=settings.host, port=settings.port)


if __name__ == "__main__":
    main()
