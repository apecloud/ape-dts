#!/usr/bin/env python3
"""Command-line entry point for ApeDTS integration tests."""

import signal
import subprocess
import sys

from integration.cli import main
from integration.reporting import console

if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        console.status(f"❌ Error: {exc}", console.RED)
        sys.exit(1)
