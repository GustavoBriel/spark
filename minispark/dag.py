"""DAGScheduler — converte a lineage de um RDD em stages executáveis.

Stages são separados por shuffles (`reduceByKey`, `groupByKey`). Dentro de
um stage, várias transformações podem rodar fundidas (`map → filter → map`
viram uma única passada na partição — *stage fusion* à la Spark).
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Optional

from rich.markup import escape

from minispark.logger import (
    CONSOLE,
    log_event,
    log_stage_end,
    log_stage_start,
)
from minispark.partition import hash_partition

SHUFFLE_OPS = {"reduceByKey", "groupByKey"}


@dataclass
class Stage:
    stage_id: int
    ops: list[tuple[str, Any]]
    num_partitions: int
    is_shuffle: bool = False
    shuffle_op: Optional[str] = None

    def describe(self) -> str:
        if self.is_shuffle:
            return f"Stage {self.stage_id} (shuffle): {self.shuffle_op}"
        ops_str = " → ".join(op for op, _ in self.ops) if self.ops else "<no-op>"
        return f"Stage {self.stage_id}: {ops_str}"


class DAGScheduler:
    def __init__(self, driver) -> None:
        self.driver = driver

    def build_stages(self, rdd) -> list[Stage]:
        """Percorre a lineage e quebra em stages nos pontos de shuffle."""
        chain = rdd.lineage()
        source = chain[0]
        num_part = source.num_partitions

        stages: list[Stage] = []
        current_ops: list[tuple[str, Any]] = []
        next_id = 0

        for r in chain[1:]:
            if r.operation in SHUFFLE_OPS:
                if current_ops:
                    stages.append(
                        Stage(
                            stage_id=next_id,
                            ops=current_ops,
                            num_partitions=num_part,
                            is_shuffle=False,
                        )
                    )
                    next_id += 1
                stages.append(
                    Stage(
                        stage_id=next_id,
                        ops=[(f"__{r.operation}", r.op_func)],
                        num_partitions=num_part,
                        is_shuffle=True,
                        shuffle_op=r.operation,
                    )
                )
                next_id += 1
                current_ops = []
            else:
                current_ops.append((r.operation, r.op_func))

        if current_ops:
            stages.append(
                Stage(
                    stage_id=next_id,
                    ops=current_ops,
                    num_partitions=num_part,
                    is_shuffle=False,
                )
            )

        return stages

    def visualize(self, rdd, stages: list[Stage]) -> None:
        """Imprime o DAG em ASCII art ANTES de executar (efeito de demo)."""
        CONSOLE.rule("[bold cyan]DAG do Job[/bold cyan]", style="cyan")
        CONSOLE.print()
        CONSOLE.print(f"RDD final: [bold]{escape(repr(rdd))}[/bold]")
        CONSOLE.print()
        # markup=False para que os [id] dos RDDs não sejam interpretados
        # como tags de estilo do Rich.
        CONSOLE.print(rdd.toDebugString(), markup=False)
        CONSOLE.print()
        if not stages:
            CONSOLE.print(
                "[dim]Nenhuma transformação além da fonte — "
                "as partições serão coletadas direto.[/dim]"
            )
        else:
            CONSOLE.print("[bold cyan]Stages planejados:[/bold cyan]")
            for s in stages:
                CONSOLE.print(f"  • [bold]{s.describe()}[/bold]")
                if s.is_shuffle:
                    CONSOLE.print(
                        "      └── redistribuição por hash + agregação local"
                    )
                else:
                    for pi in range(s.num_partitions):
                        marker = (
                            "└──" if pi == s.num_partitions - 1 else "├──"
                        )
                        CONSOLE.print(
                            f"      {marker} Partição {pi}  → executor disponível"
                        )
        CONSOLE.rule(style="cyan")
        CONSOLE.print()

    def execute(self, rdd) -> list[list[Any]]:
        """Executa todos os stages e devolve a lista de partições finais."""
        source = rdd.lineage()[0]
        assert source._partitions is not None, (
            f"RDD-fonte {source!r} não tem partições materializadas"
        )
        partitions: list[list] = [list(p) for p in source._partitions]

        stages = self.build_stages(rdd)
        self.visualize(rdd, stages)

        for stage in stages:
            log_stage_start(
                stage.stage_id,
                stage.num_partitions,
                "shuffle" if stage.is_shuffle else "map",
            )
            t0 = time.time()
            if stage.is_shuffle:
                partitions = self._run_shuffle(stage, partitions)
            else:
                partitions = self.driver.submit_stage(
                    stage.stage_id, partitions, stage.ops
                )
            self.driver.flush_logs()
            log_stage_end(stage.stage_id, time.time() - t0)

        self.driver.flush_logs()
        return partitions

    def _run_shuffle(
        self, stage: Stage, input_partitions: list[list]
    ) -> list[list]:
        """Implementa o shuffle: junta pares (k, v), redistribui por hash da
        chave entre `stage.num_partitions` buckets, depois agrega em paralelo.
        """
        log_event(
            f"🔀 Shuffle {stage.shuffle_op}: coletando pares e redistribuindo "
            f"por hash da chave",
            style="bold magenta",
        )
        todos_pares: list = []
        for p in input_partitions:
            todos_pares.extend(p)
        log_event(
            f"   total de pares antes do shuffle: {len(todos_pares):,}",
            style="dim magenta",
        )
        buckets = hash_partition(todos_pares, stage.num_partitions)
        for i, b in enumerate(buckets):
            log_event(
                f"   bucket {i}: {len(b):,} pares",
                style="dim magenta",
            )
        return self.driver.submit_stage(stage.stage_id, buckets, stage.ops)
