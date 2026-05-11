"""Configuração compartilhada do pytest.

Garante que o pacote `minispark` esteja no `sys.path` independente de onde
o pytest seja invocado, e expõe fixtures comuns.
"""

from __future__ import annotations

import os
import sys

import pytest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

from minispark import MiniSparkContext  # noqa: E402


@pytest.fixture(scope="module")
def sc():
    """Contexto compartilhado por módulo de teste — evita recriar o pool
    de workers a cada teste (cada `MiniSparkContext.__init__` faz spawn
    de N processos no Windows, e isso leva ~200ms cada)."""
    contexto = MiniSparkContext(num_workers=2)
    yield contexto
    contexto.stop()
