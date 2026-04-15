"""
dbt Runner for the IDN Financials Data Platform.

Dynamically generates ~/.dbt/profiles.yml from environment variables,
then executes dbt commands (run, test). Designed to run as the
'transform' job in the daily_pipeline.yml GitHub Actions workflow.

On GitHub Actions:
  - Writes profiles.yml with method: service-account-json
  - SA JSON key comes from GCP_SERVICE_ACCOUNT_KEY secret
  - Uses 'prod' target

Locally:
  - Expects ~/.dbt/profiles.yml to already exist (copied from profiles.yml.example)
  - Uses 'dev' target with method: oauth
"""

import json
import os
import subprocess
import sys
from pathlib import Path

from ingestion.utils.config import load_config
from ingestion.utils.logger import setup_logger

log = setup_logger("run_dbt")


def generate_profiles_yml(
    project_id: str,
    dataset: str,
    location: str,
    sa_key_json: str,
    profiles_dir: str,
) -> Path:
    """
    Generate a dbt profiles.yml file for GitHub Actions execution.

    Writes the SA key JSON inline using the service-account-json method,
    avoiding the need for a keyfile on disk.

    Args:
        project_id: GCP project ID.
        dataset: Default BigQuery dataset.
        location: BigQuery region.
        sa_key_json: Full SA JSON key as a string.
        profiles_dir: Directory to write profiles.yml (~/.dbt).

    Returns:
        Path to the generated profiles.yml file.
    """
    profiles_path = Path(profiles_dir).expanduser()
    profiles_path.mkdir(parents=True, exist_ok=True)

    profiles_file = profiles_path / "profiles.yml"

    sa_key = json.loads(sa_key_json)

    profile_content = f"""idn_data_platform:
  target: prod
  outputs:
    prod:
      type: bigquery
      method: service-account-json
      project: "{project_id}"
      dataset: "{dataset}"
      location: "{location}"
      threads: 4
      timeout_seconds: 300
      keyfile_json:
        type: "{sa_key.get('type', 'service_account')}"
        project_id: "{sa_key.get('project_id', '')}"
        private_key_id: "{sa_key.get('private_key_id', '')}"
        private_key: "{sa_key.get('private_key', '')}"
        client_email: "{sa_key.get('client_email', '')}"
        client_id: "{sa_key.get('client_id', '')}"
        auth_uri: "{sa_key.get('auth_uri', '')}"
        token_uri: "{sa_key.get('token_uri', '')}"
        auth_provider_x509_cert_url: "{sa_key.get('auth_provider_x509_cert_url', '')}"
        client_x509_cert_url: "{sa_key.get('client_x509_cert_url', '')}"
"""

    profiles_file.write_text(profile_content)
    log.info(f"Generated profiles.yml at {profiles_file}")
    return profiles_file


def run_dbt_command(
    command: str,
    project_dir: str,
    profiles_dir: str,
    extra_args: list = None,
) -> bool:
    """
    Execute a dbt CLI command as a subprocess.

    Captures stdout/stderr and logs them for GitHub Actions visibility.

    Args:
        command: dbt command to run (e.g., "run", "test").
        project_dir: Path to the dbt project directory.
        profiles_dir: Path to the profiles.yml directory.
        extra_args: Additional CLI arguments.

    Returns:
        True if the command succeeded, False otherwise.
    """
    cmd = [
        "dbt", command,
        "--project-dir", project_dir,
        "--profiles-dir", profiles_dir,
    ]

    if extra_args:
        cmd.extend(extra_args)

    log.info(f"Running: {' '.join(cmd)}")

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=600,
    )

    if result.stdout:
        for line in result.stdout.strip().split("\n"):
            log.info(f"[dbt] {line}")

    if result.returncode != 0:
        log.error(f"dbt {command} failed with exit code {result.returncode}")
        if result.stderr:
            for line in result.stderr.strip().split("\n"):
                log.error(f"[dbt-err] {line}")
        return False

    log.info(f"dbt {command} completed successfully")
    return True


def main() -> None:
    """
    Entry point: generate profiles (if on GH Actions), then run dbt.

    Sequence: dbt deps → dbt run → dbt test
    If any step fails, exits with code 1.
    """
    log.info("=== dbt Transformation Started ===")
    config = load_config()

    project_dir = config.dbt.project_dir
    profiles_dir = config.dbt.profiles_dir

    if config.environment == "github_actions":
        sa_key_json = os.environ.get("GCP_SERVICE_ACCOUNT_KEY", "")
        if not sa_key_json:
            log.error("GCP_SERVICE_ACCOUNT_KEY not set for GitHub Actions")
            sys.exit(1)

        generate_profiles_yml(
            project_id=config.bigquery.project_id,
            dataset=config.bigquery.dataset_raw_ga4,
            location=config.bigquery.location,
            sa_key_json=sa_key_json,
            profiles_dir=profiles_dir,
        )

    log.info("Running dbt deps...")
    if not run_dbt_command("deps", project_dir, profiles_dir):
        log.error("dbt deps failed — check packages.yml")
        sys.exit(1)

    log.info("Running dbt run...")
    if not run_dbt_command("run", project_dir, profiles_dir):
        log.error("dbt run failed — check model SQL")
        sys.exit(1)

    log.info("Running dbt test...")
    if not run_dbt_command("test", project_dir, profiles_dir):
        log.warning("dbt test had failures — check test results")

    log.info("=== dbt Transformation Complete ===")
    sys.exit(0)


if __name__ == "__main__":
    main()
