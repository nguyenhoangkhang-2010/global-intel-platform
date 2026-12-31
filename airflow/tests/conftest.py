"""Puts airflow/include on the path, as the Airflow container does with PYTHONPATH."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "include"))
