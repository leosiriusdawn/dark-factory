"""Applies the operator's per-logger level overrides (``server.log_levels``) to this process's loggers."""

import logging
from collections.abc import Mapping

from fused_memory.config.schema import LoggerLevelName

logger = logging.getLogger(__name__)


def apply_logger_levels(levels: Mapping[str, LoggerLevelName]) -> None:
    for name, level in levels.items():
        logging.getLogger(name).setLevel(level)
        logger.info('Logger level override: %s=%s', name, level)
