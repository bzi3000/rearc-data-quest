import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))
sys.path.insert(0, str(Path(__file__).resolve().parent))

try:  # Spark fixtures only when pyspark is installed
    import pyspark  # noqa: F401
    from pipeline_helpers import dp, spark  # noqa: F401
except ImportError:
    pass
