"""RDD — Resilient Distributed Dataset.

A classe central da engine. Cada operação encadeada produz um novo RDD
(lineage) sem executar nada — a execução é disparada por uma **ação**
(collect, count, ...) que delega ao `DAGScheduler` do contexto.

Invariante: apenas RDDs-fonte (criados por `parallelize`, `textFile`,
`readCSV`) têm partições materializadas. RDDs derivados guardam só a
referência ao pai e à operação aplicada.
"""

from __future__ import annotations

import uuid
from collections import Counter
from functools import reduce as _reduce
from typing import Any, Callable, Optional


class RDD:
    def __init__(
        self,
        context: Any,
        partitions: Optional[list[list[Any]]] = None,
        num_partitions: int = 1,
        parent: Optional["RDD"] = None,
        operation: str = "<unknown>",
        op_func: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.id: str = uuid.uuid4().hex[:6]
        self.context = context
        self._partitions = partitions
        self.num_partitions = num_partitions
        self.parent = parent
        self.operation = operation
        self.op_func = op_func

    # ---------- transformações (lazy) ----------

    def map(self, func: Callable[[Any], Any]) -> "RDD":
        return RDD(self.context, None, self.num_partitions, self, "map", func)

    def filter(self, func: Callable[[Any], bool]) -> "RDD":
        return RDD(
            self.context, None, self.num_partitions, self, "filter", func
        )

    def flatMap(self, func: Callable[[Any], Any]) -> "RDD":
        return RDD(
            self.context, None, self.num_partitions, self, "flatMap", func
        )

    def distinct(self) -> "RDD":
        """Local-distinct por partição (sem shuffle global — simplificação
        didática). Boa aproximação quando os dados já estão particionados
        por hash da chave."""
        return RDD(
            self.context, None, self.num_partitions, self, "distinct", None
        )

    def reduceByKey(self, func: Callable[[Any, Any], Any]) -> "RDD":
        """Reduz pares `(k, v)` por chave usando `func(v1, v2) -> v`.
        Dispara um **shuffle** quando o stage for executado."""
        return RDD(
            self.context,
            None,
            self.num_partitions,
            self,
            "reduceByKey",
            func,
        )

    def groupByKey(self) -> "RDD":
        """Agrupa pares `(k, v)` por chave em `(k, [v1, v2, ...])`.
        Dispara um **shuffle**."""
        return RDD(
            self.context, None, self.num_partitions, self, "groupByKey", None
        )

    # ---------- ações ----------

    def collect(self) -> list[Any]:
        """Coleta todos os elementos em uma lista no driver."""
        partitions = self.context.scheduler.execute(self)
        out: list[Any] = []
        for p in partitions:
            out.extend(p)
        return out

    def count(self) -> int:
        return sum(len(p) for p in self.context.scheduler.execute(self))

    def take(self, n: int) -> list[Any]:
        partitions = self.context.scheduler.execute(self)
        out: list[Any] = []
        for p in partitions:
            for x in p:
                out.append(x)
                if len(out) >= n:
                    return out
        return out

    def first(self) -> Any:
        items = self.take(1)
        if not items:
            raise ValueError("RDD vazio — first() não tem elementos")
        return items[0]

    def reduce(self, func: Callable[[Any, Any], Any]) -> Any:
        """Reduz todos os elementos a um único valor. Implementação
        didática: coleta no driver e aplica `functools.reduce`."""
        todos = self.collect()
        if not todos:
            raise ValueError("RDD vazio — reduce() requer ao menos 1 elemento")
        return _reduce(func, todos)

    def countByKey(self) -> dict[Any, int]:
        c: Counter = Counter()
        for p in self.context.scheduler.execute(self):
            for k, _v in p:
                c[k] += 1
        return dict(c)

    # ---------- introspecção ----------

    def lineage(self) -> list["RDD"]:
        chain: list[RDD] = []
        cur: Optional[RDD] = self
        while cur is not None:
            chain.append(cur)
            cur = cur.parent
        chain.reverse()
        return chain

    def toDebugString(self) -> str:
        lines = [f"DAG do RDD[{self.id}]:"]
        for i, rdd in enumerate(self.lineage()):
            indent = "   " * i
            extra = ""
            if rdd._partitions is not None:
                extra = f"  ({rdd.num_partitions} partições materializadas)"
            lines.append(
                f"{indent}└─ RDD[{rdd.id}] {rdd.operation}{extra}"
            )
        return "\n".join(lines)

    def __repr__(self) -> str:
        return f"RDD[{self.id}]({self.operation})"
