"""minispark — simulação didática do Apache Spark.

Pacote criado para fins de ensino de Big Data. Implementa um subconjunto
da API do Spark (RDDs lazy, DAGScheduler, executores em processos,
fault tolerance via lineage) construído do zero em Python puro.
"""

import sys as _sys

# No Windows, o console default usa cp1252 e quebra ao imprimir caracteres
# box-drawing (└─, ─, …) e emojis usados em toDebugString() e nos logs
# coloridos. Forçamos UTF-8 em stdout/stderr para a demo rodar igual em
# qualquer SO sem precisar mexer em variáveis de ambiente.
for _stream in (_sys.stdout, _sys.stderr):
    if hasattr(_stream, "reconfigure"):
        try:
            _stream.reconfigure(encoding="utf-8")
        except Exception:
            pass

from minispark.context import MiniSparkContext  # noqa: E402
from minispark.fault_tolerance import kill_worker_after  # noqa: E402
from minispark.rdd import RDD  # noqa: E402

__all__ = ["MiniSparkContext", "RDD", "kill_worker_after"]
__version__ = "0.2.0"
