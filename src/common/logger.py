"""Process-wide logging setup.

The log level comes from the ``LOG_LEVEL`` environment variable. The default
matches ``configs/app.yaml``.
"""

from __future__ import annotations

import logging
import os

from src.common.constants import LOG_LEVEL_ENV

_CONFIGURED = False
_LOGGER_NAMESPACE = "traffic"


def get_logger(name: str, level: str | None = None) -> logging.Logger:
    """Return a logger under the ``traffic`` namespace.

    ``name`` may be a module name. A second call updates the level and does not
    add another handler.
    """

    global _CONFIGURED
    resolved = (level or os.environ.get(LOG_LEVEL_ENV) or "INFO").upper()
    if resolved not in logging.getLevelNamesMapping():
        raise ValueError(f"Unknown log level: {resolved}")

    namespace = logging.getLogger(_LOGGER_NAMESPACE)
    if not _CONFIGURED:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s %(levelname)s %(name)s %(message)s",
                datefmt="%Y-%m-%dT%H:%M:%SZ",
            )
        )
        namespace.addHandler(handler)
        namespace.propagate = False
        _CONFIGURED = True
    namespace.setLevel(resolved)

    if not name or name == _LOGGER_NAMESPACE:
        return namespace
    if name.startswith(f"{_LOGGER_NAMESPACE}."):
        logger_name = name
    else:
        logger_name = f"{_LOGGER_NAMESPACE}.{name}"
    logger = logging.getLogger(logger_name)
    logger.setLevel(resolved)
    return logger
