"""Driver — coordena workers, distribui tarefas e cuida de fault tolerance.

Mantém um pool de `N` workers (processos separados). Cada `submit_stage`:
- gera um `job_id` único;
- empurra `K` tarefas (uma por partição) na `task_queue` compartilhada;
- aguarda `K` resultados na `result_queue`;
- detecta workers mortos via `Process.is_alive()` e ressubmete partições
  perdidas, subindo workers novos para manter o pool.
"""

from __future__ import annotations

import multiprocessing as mp
import queue
import random
import threading
import time
from dataclasses import dataclass
from typing import Optional

import cloudpickle

from minispark.executor import executor_main
from minispark.logger import (
    log_driver,
    log_event,
    log_worker,
)


@dataclass
class WorkerRecord:
    worker_id: int
    process: mp.Process


class Driver:
    TASK_TIMEOUT_POR_PART = 30.0  # segundos por partição até desistir

    def __init__(self, num_workers: int, failure_probability: float = 0.0):
        self.num_workers = num_workers
        self.failure_probability = failure_probability
        ctx = mp.get_context()
        self.task_queue = ctx.Queue()
        self.result_queue = ctx.Queue()
        self.log_queue = ctx.Queue()
        self.workers: list[WorkerRecord] = []
        self._next_worker_id = 1
        self._job_counter = 0

        for _ in range(num_workers):
            self._spawn_worker()

        self._stop_event = threading.Event()
        self._log_thread = threading.Thread(
            target=self._log_pump, daemon=True, name="minispark-log-pump"
        )
        self._log_thread.start()

        # Espera o pool inteiro reportar pronto antes de aceitar trabalho.
        # No Windows, `spawn` leva ~100-200ms por worker (precisa importar
        # o módulo); sem esta barreira, o primeiro worker que sobe pega
        # todas as tarefas e a demo perde o efeito de paralelismo.
        self._wait_workers_ready(num_workers, timeout=20.0)

    # ---------- ciclo de vida do pool ----------

    def _spawn_worker(self) -> int:
        wid = self._next_worker_id
        self._next_worker_id += 1
        ctx = mp.get_context()
        p = ctx.Process(
            target=executor_main,
            args=(
                wid,
                self.task_queue,
                self.result_queue,
                self.log_queue,
                self.failure_probability,
            ),
            name=f"minispark-worker-{wid}",
            daemon=True,
        )
        p.start()
        self.workers.append(WorkerRecord(worker_id=wid, process=p))
        return wid

    def stop(self) -> None:
        for _ in list(self.workers):
            try:
                self.task_queue.put(None)
            except Exception:
                pass
        time.sleep(0.2)
        for rec in list(self.workers):
            rec.process.join(timeout=1.0)
            if rec.process.is_alive():
                rec.process.terminate()
                rec.process.join(timeout=0.5)
        self._stop_event.set()
        time.sleep(0.2)

    def _wait_workers_ready(self, n: int, timeout: float = 20.0) -> None:
        prontos = 0
        deadline = time.time() + timeout
        while prontos < n and time.time() < deadline:
            try:
                entry = self.result_queue.get(timeout=0.2)
            except queue.Empty:
                continue
            if entry[0] == "worker_ready":
                prontos += 1
        if prontos < n:
            log_event(
                f"⚠️  apenas {prontos}/{n} workers reportaram pronto após "
                f"{timeout}s — seguindo mesmo assim",
                style="bold yellow",
            )
        else:
            log_event(
                f"✓ pool pronto: {prontos}/{n} workers online",
                style="bold green",
            )

    # ---------- thread que centraliza logs dos workers ----------

    def _log_pump(self) -> None:
        while not self._stop_event.is_set():
            try:
                entry = self.log_queue.get(timeout=0.1)
            except queue.Empty:
                continue
            except (OSError, EOFError):
                return
            kind = entry[0]
            if kind == "worker":
                _, wid, pid, ts, msg = entry
                # Usa o timestamp do envio (quando o worker DE FATO fez a
                # operação), e não o do momento em que esta thread processou
                # a fila — assim a ordem cronológica fica preservada visualmente.
                log_worker(wid, pid, msg, ts=ts)
            elif kind == "driver":
                _, _ts, msg = entry
                log_driver(msg)

    # ---------- submissão de stages ----------

    def submit_stage(
        self,
        stage_id: int,
        partitions: list[list],
        ops: list[tuple[str, object]],
    ) -> list[list]:
        """Executa `ops` sobre cada partição em paralelo. Retorna a lista de
        partições resultantes, na mesma ordem de entrada.
        """
        self._job_counter += 1
        job_id = self._job_counter
        ops_blob = cloudpickle.dumps(ops)
        num_part = len(partitions)

        pending: set[int] = set(range(num_part))
        assignments: dict[int, int] = {}  # partition_id -> worker_id
        results: dict[int, list] = {}
        worker_status: dict[int, str] = {}  # apenas para diagnóstico

        for pid_idx, part_data in enumerate(partitions):
            self.task_queue.put(
                (job_id, stage_id, pid_idx, part_data, ops_blob)
            )

        deadline = time.time() + self.TASK_TIMEOUT_POR_PART * max(1, num_part)

        while pending:
            self._check_dead_workers(
                job_id, stage_id, pending, assignments, partitions, ops_blob
            )

            try:
                entry = self.result_queue.get(timeout=0.2)
            except queue.Empty:
                if time.time() > deadline:
                    raise TimeoutError(
                        f"Stage {stage_id} excedeu timeout. "
                        f"Pendentes: {sorted(pending)}"
                    )
                continue

            kind = entry[0]
            if kind == "worker_ready":
                # Novo worker subiu (após fault tolerance) — está pronto.
                continue
            if kind == "started":
                _, jid, _sid, partition_id, wid, _pid = entry
                if jid == job_id and partition_id in pending:
                    assignments[partition_id] = wid
                    worker_status[wid] = "busy"
            elif kind == "completed":
                _, jid, _sid, partition_id, wid, _pid, result, _dur = entry
                if jid == job_id and partition_id in pending:
                    results[partition_id] = result
                    pending.discard(partition_id)
                    assignments.pop(partition_id, None)
                    worker_status[wid] = "idle"
            elif kind == "failed":
                _, jid, _sid, partition_id, wid, _pid, err, _tb = entry
                if jid == job_id and partition_id in pending:
                    log_event(
                        f"⚠️  Worker-{wid} reportou falha na partição "
                        f"{partition_id}: {err}",
                        style="bold red",
                    )
                    log_event(
                        f"🔄 Recomputando partição {partition_id} via lineage…",
                        style="bold yellow",
                    )
                    assignments.pop(partition_id, None)
                    self.task_queue.put(
                        (
                            job_id,
                            stage_id,
                            partition_id,
                            partitions[partition_id],
                            ops_blob,
                        )
                    )

        # Pequena pausa para a thread de log pump drenar mensagens que os
        # workers podem ter enviado nos últimos milissegundos. Sem isso, o
        # próximo `log_stage_end` apareceria antes dos últimos logs de
        # worker no terminal e a leitura ficaria fora de ordem.
        self.flush_logs()
        return [results[i] for i in range(num_part)]

    def flush_logs(self, pause: float = 0.08) -> None:
        """Espera a thread de log pump processar mensagens pendentes."""
        time.sleep(pause)

    def _check_dead_workers(
        self,
        job_id: int,
        stage_id: int,
        pending: set[int],
        assignments: dict[int, int],
        partitions: list[list],
        ops_blob: bytes,
    ) -> None:
        mortos: list[WorkerRecord] = [
            r for r in self.workers if not r.process.is_alive()
        ]
        if not mortos:
            return

        for rec in mortos:
            self.workers.remove(rec)
            log_event(
                f"💀 Worker-{rec.worker_id} (PID={rec.process.pid}) "
                f"não respondeu — declarado morto!",
                style="bold red",
            )
            perdidas = [
                pid_idx
                for pid_idx, wid in assignments.items()
                if wid == rec.worker_id
            ]
            for pid_idx in perdidas:
                log_event(
                    f"🔍 Partição {pid_idx} estava sendo processada por "
                    f"Worker-{rec.worker_id}",
                    style="yellow",
                )
                assignments.pop(pid_idx, None)
                self.task_queue.put(
                    (
                        job_id,
                        stage_id,
                        pid_idx,
                        partitions[pid_idx],
                        ops_blob,
                    )
                )
                log_event(
                    f"🔄 Re-submetendo partição {pid_idx} via lineage…",
                    style="bold yellow",
                )

        # Sobe workers novos para manter o pool no tamanho original.
        for _ in mortos:
            novo_wid = self._spawn_worker()
            log_event(
                f"🆙 Subindo novo Worker-{novo_wid} para manter o pool",
                style="bold green",
            )

    # ---------- API de demonstração (fault tolerance) ----------

    def kill_random_worker(self) -> Optional[int]:
        """Mata um worker aleatório. Usado pelo módulo `fault_tolerance`."""
        if not self.workers:
            return None
        rec = random.choice(self.workers)
        log_event(
            f"☠️  [DEMO] kill_random_worker() acionado — "
            f"derrubando Worker-{rec.worker_id} (PID={rec.process.pid})",
            style="bold red",
        )
        rec.process.terminate()
        return rec.worker_id
