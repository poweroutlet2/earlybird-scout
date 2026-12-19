import logging
import os
from typing import Callable, Optional

_logger_factory: Optional[Callable[[str, int], logging.Logger]] = None


def configure_logger_factory(
    factory: Optional[Callable[[str, int], logging.Logger]],
) -> None:
    global _logger_factory
    _logger_factory = factory


def get_logger(
    name: str = "earlybird_scout", level: int | None = None
) -> logging.Logger:
    if level is None:
        level_name = os.getenv("LOG_LEVEL", "INFO").upper()
        level = getattr(logging, level_name, logging.INFO)

    if _logger_factory is not None:
        return _logger_factory(name, level)

    logger = logging.getLogger(name)
    logger.setLevel(level)

    if not logger.handlers:
        console_handler = logging.StreamHandler()
        console_handler.setLevel(level)
        console_handler.setFormatter(
            logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
        )
        logger.addHandler(console_handler)

    logger.propagate = True
    return logger
