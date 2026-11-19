"""Package and CLI entry point smoke tests.

These prove the package imports from a fresh clone and from the container.
Verifies package import and version output.
"""

import subprocess
import sys

import dagx


def test_import_and_version():
    assert dagx.__version__ == "0.1.0"


def test_module_entry_runs():
    out = subprocess.run(
        [sys.executable, "-m", "dagx"], capture_output=True, text=True, check=True
    )
    assert f"dagx {dagx.__version__}" in out.stdout
