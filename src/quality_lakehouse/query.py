"""Run one SQL query against the local tables.

Run it with:  uv run python -m quality_lakehouse.query "SELECT * FROM quality.findings"
"""

import sys

from quality_lakehouse.session import local_spark

if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit('usage: python -m quality_lakehouse.query "SELECT ..."')
    local_spark().sql(sys.argv[1]).show(50, truncate=False)
