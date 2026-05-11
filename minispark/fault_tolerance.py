"""Funções de simulação de falhas para a demonstração ao vivo.

A engine já detecta sozinha workers mortos (via `Process.is_alive()` no
loop do driver) e ressubmete as partições afetadas usando a lineage do
RDD. Este módulo só serve para *provocar* a morte em horário pré-marcado
durante a demo.
"""

from __future__ import annotations

import threading
import time


def kill_worker_after(driver, delay_seconds: float) -> threading.Thread:
    """Agenda a morte de um worker aleatório após `delay_seconds`.

    Retorna a thread (daemon) responsável pelo kill, caso o chamador queira
    sincronizar / cancelar.
    """

    def _bomb() -> None:
        time.sleep(delay_seconds)
        driver.kill_random_worker()

    t = threading.Thread(
        target=_bomb, daemon=True, name=f"kill-bomb-{delay_seconds}s"
    )
    t.start()
    return t
