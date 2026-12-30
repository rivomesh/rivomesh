"""Keep the original StarRocks acceptance command reproducible."""
from pathlib import Path
import sys
from analytical_worker import run

if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve(), "STARROCKS")
