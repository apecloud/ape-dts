#!/usr/bin/env python3
"""Command-line entry point for ApeDTS integration tests."""

import signal
import subprocess
import sys

import yaml

from integration.cli import main

if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
    except (ValueError, OSError, yaml.YAMLError, subprocess.CalledProcessError) as exc:
        sys.exit(f"Error: {exc}")
