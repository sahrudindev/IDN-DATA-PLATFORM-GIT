"""
Centralized configuration loader for the IDN Financials Data Platform.

Handles two environments:
  - "local": loads variables from .env file via python-dotenv
  - "github_actions": expects all variables pre-injected by GitHub Secrets

Every configurable value in the platform flows through this module.
No other module should call os.environ directly — always import from here.
"""

import os
import sys
from dataclasses import dataclass

from dotenv import load_dotenv

from ingestion.utils.logger import setup_logger

log = setup_logger("config")


@dataclass(frozen=True)
class BigQueryConfig:
    """BigQuery connection and dataset configuration."""

    project_id: str
    dataset_raw_ga4: str
    dataset_raw_gsc: str
    location: str


@dataclass(frozen=True)
class GA4Config:
    """Google Analytics 4 API configuration."""

    property_id: str


@dataclass(frozen=True)
class GSCConfig:
    """Google Search Console API configuration."""

    site_url: str


@dataclass(frozen=True)
class TelegramConfig:
    """Telegram Bot API configuration."""

    bot_token: str
    chat_id: str


@dataclass(frozen=True)
class DbtConfig:
    """dbt project configuration."""

    project_dir: str
    profiles_dir: str


@dataclass(frozen=True)
class PlatformConfig:
    """Top-level configuration container for the entire platform."""

    environment: str
    bigquery: BigQueryConfig
    ga4: GA4Config
    gsc: GSCConfig
    telegram: TelegramConfig
    dbt: DbtConfig


def _get_required_env(var_name: str) -> str:
    """
    Retrieve a required environment variable or exit with a clear error.

    Args:
        var_name: The environment variable name to look up.

    Returns:
        The value of the environment variable.

    Raises:
        SystemExit: If the variable is not set or is empty.
    """
    value = os.environ.get(var_name, "").strip()
    if not value:
        log.error(f"Missing required environment variable: {var_name}")
        sys.exit(1)
    return value


def _get_optional_env(var_name: str, default: str) -> str:
    """
    Retrieve an optional environment variable with a fallback default.

    Args:
        var_name: The environment variable name to look up.
        default: Fallback value if the variable is not set.

    Returns:
        The value of the environment variable or the default.
    """
    return os.environ.get(var_name, default).strip()


def load_config() -> PlatformConfig:
    """
    Load and validate all platform configuration from environment variables.

    In "local" mode, loads .env file first. In "github_actions" mode,
    expects all variables to be pre-injected by GitHub Secrets.

    Returns:
        A fully populated PlatformConfig instance.
    """
    environment = _get_optional_env("ENVIRONMENT", "local")

    if environment == "local":
        dotenv_loaded = load_dotenv()
        if dotenv_loaded:
            log.info("Loaded .env file for local development")
        else:
            log.warning("No .env file found — using system environment variables")
    else:
        log.info(f"Running in {environment} mode — skipping .env file")

    config = PlatformConfig(
        environment=environment,
        bigquery=BigQueryConfig(
            project_id=_get_required_env("BIGQUERY_PROJECT_ID"),
            dataset_raw_ga4=_get_required_env("BIGQUERY_DATASET_RAW_GA4"),
            dataset_raw_gsc=_get_required_env("BIGQUERY_DATASET_RAW_GSC"),
            location=_get_optional_env("BIGQUERY_LOCATION", "asia-southeast2"),
        ),
        ga4=GA4Config(
            property_id=_get_required_env("GA4_PROPERTY_ID"),
        ),
        gsc=GSCConfig(
            site_url=_get_required_env("GSC_SITE_URL"),
        ),
        telegram=TelegramConfig(
            bot_token=_get_required_env("TELEGRAM_BOT_TOKEN"),
            chat_id=_get_required_env("TELEGRAM_CHAT_ID"),
        ),
        dbt=DbtConfig(
            project_dir=_get_optional_env("DBT_PROJECT_DIR", "dbt"),
            profiles_dir=_get_optional_env("DBT_PROFILES_DIR", "~/.dbt"),
        ),
    )

    log.info(f"Configuration loaded — project: {config.bigquery.project_id}")
    return config
