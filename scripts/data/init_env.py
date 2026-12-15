"""Create a persistent Airflow Fernet key in the existing, gitignored Core .env."""

from pathlib import Path

from data_env import ensure_data_env


if __name__ == "__main__":
    ensure_data_env(Path(__file__).resolve().parents[2])
    print("Data environment ready; existing Airflow Fernet key preserved.")
