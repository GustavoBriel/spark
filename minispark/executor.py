"""Executor — worker que roda como `multiprocessing.Process`.

Cada worker é um processo independente que consome tarefas de uma fila
compartilhada e devolve resultados por outra. Tarefas contêm a partição
e a cadeia de operações (em bytes, serializada com `cloudpickle`).
"""

from __future__ import annotations

import os
import random
import time
import traceback
from typing import Any

import cloudpickle


def executor_main(
    worker_id: int,
    task_queue,
    result_queue,
    log_queue,
    failure_probability: float = 0.0,
) -> None:
    """Loop principal do worker.

    Sai do loop ao receber `None` (poison pill) ou ser terminado pelo SO.
    """
    pid = os.getpid()
    rng = random.Random(os.getpid())

    # Sinaliza ao driver, ANTES de qualquer trabalho, que este worker
    # está pronto. O driver bloqueia até receber `N` desses no início
    # do contexto, garantindo que o pool inteiro entra no primeiro stage.
    result_queue.put(("worker_ready", worker_id, pid))

    def _log(msg: str) -> None:
        log_queue.put(("worker", worker_id, pid, time.time(), msg))

    _log(f"online (failure_probability={failure_probability:.2f})")

    while True:
        try:
            task = task_queue.get()
        except (KeyboardInterrupt, EOFError):
            return
        if task is None:
            _log("recebeu poison pill — encerrando")
            return

        job_id, stage_id, partition_id, partition_data, ops_blob = task

        # Sinaliza ao driver que pegou a tarefa (essencial para fault tolerance).
        result_queue.put(
            ("started", job_id, stage_id, partition_id, worker_id, pid)
        )
        _log(
            f"recebeu partição {partition_id} do stage {stage_id} "
            f"({len(partition_data)} elementos)"
        )

        try:
            # Modo instável: pode falhar com a probabilidade configurada.
            if failure_probability > 0 and rng.random() < failure_probability:
                raise RuntimeError(
                    f"falha simulada (modo instável) na partição {partition_id}"
                )

            t0 = time.time()
            ops = cloudpickle.loads(ops_blob)
            result = _process_partition(partition_data, ops)
            duration = time.time() - t0
            _log(
                f"partição {partition_id} concluída em {duration*1000:.0f}ms "
                f"({len(result)} elementos de saída)"
            )
            result_queue.put(
                (
                    "completed",
                    job_id,
                    stage_id,
                    partition_id,
                    worker_id,
                    pid,
                    result,
                    duration,
                )
            )
        except Exception as e:
            tb = traceback.format_exc()
            _log(f"💀 falha na partição {partition_id}: {e}")
            result_queue.put(
                (
                    "failed",
                    job_id,
                    stage_id,
                    partition_id,
                    worker_id,
                    pid,
                    str(e),
                    tb,
                )
            )


def _process_partition(
    data: list[Any], ops: list[tuple[str, Any]]
) -> list[Any]:
    """Aplica a cadeia de operações na partição, sequencialmente.

    Suporta:
    - `map`, `filter`, `flatMap`, `distinct` — transformações puras.
    - `__reduceByKey`, `__groupByKey` — lado pós-shuffle das agregações.
    """
    for op_type, op_func in ops:
        if op_type == "map":
            data = [op_func(x) for x in data]
        elif op_type == "filter":
            data = [x for x in data if op_func(x)]
        elif op_type == "flatMap":
            novo: list[Any] = []
            for x in data:
                novo.extend(op_func(x))
            data = novo
        elif op_type == "distinct":
            visto: set = set()
            unicos: list[Any] = []
            for x in data:
                if x not in visto:
                    visto.add(x)
                    unicos.append(x)
            data = unicos
        elif op_type == "__reduceByKey":
            acc: dict = {}
            for k, v in data:
                if k in acc:
                    acc[k] = op_func(acc[k], v)
                else:
                    acc[k] = v
            data = list(acc.items())
        elif op_type == "__groupByKey":
            grupos: dict = {}
            for k, v in data:
                grupos.setdefault(k, []).append(v)
            data = list(grupos.items())
        else:
            raise ValueError(f"Operação desconhecida no executor: {op_type!r}")
    return data
