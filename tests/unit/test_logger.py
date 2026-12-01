import logging

import pytest

from src.common.logger import get_logger


def test_get_logger_emits_under_traffic_namespace(caplog: pytest.LogCaptureFixture) -> None:
    logger = get_logger("unit.config", level="INFO")
    assert logger.name == "traffic.unit.config"
    parent = logging.getLogger("traffic")
    parent.addHandler(caplog.handler)
    try:
        logger.info("foundation ready")
    finally:
        parent.removeHandler(caplog.handler)
    assert "foundation ready" in caplog.text


def test_unknown_level_is_rejected() -> None:
    with pytest.raises(ValueError, match="Unknown log level"):
        get_logger("unit.bad", level="LOUD")
