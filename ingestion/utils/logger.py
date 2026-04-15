"""
Centralized logging configuration for the IDN Financials Data Platform.

Uses loguru as the sole logging library. All modules import `logger` from here
to ensure consistent formatting across ingestion, transformation, and reporting.

On GitHub Actions:
  - Logs go to stdout (captured automatically by GH Actions log viewer)
  - Format includes timestamp, level, module name, and message

Locally:
  - Same stdout output for development debugging
  - No file rotation needed (GH Actions handles log retention)
"""

import sys

from loguru import logger


def setup_logger(module_name: str) -> logger:
    """
    Configure and return a loguru logger bound to a specific module name.

    Removes default loguru handler and replaces with a formatted stdout handler.
    The module name appears in every log line for easy filtering in GH Actions.

    Args:
        module_name: Name of the calling module (e.g., "ga4_ingestion").

    Returns:
        A loguru logger instance bound with the module context.
    """
    logger.remove()

    log_format = (
        "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
        "<level>{level: <8}</level> | "
        "<cyan>{extra[module]}</cyan> | "
        "<level>{message}</level>"
    )

    logger.add(
        sys.stdout,
        format=log_format,
        level="DEBUG",
        colorize=True,
        backtrace=True,
        diagnose=False,
    )

    bound_logger = logger.bind(module=module_name)
    return bound_logger
