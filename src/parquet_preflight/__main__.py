"""Allow running via `python -m parquet_preflight`."""

import sys

from parquet_preflight.cli import main

if __name__ == "__main__":
    sys.exit(main())

