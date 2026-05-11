"""MiniSparkContext — entry point da engine para o código de usuário.

Análogo ao `SparkContext` do PySpark. Cria e mantém o `Driver` (pool de
workers em processos) e o `DAGScheduler` (montagem e execução de stages).
"""

from __future__ import annotations

import csv
from typing import Any, Iterable, Optional

from minispark.dag import DAGScheduler
from minispark.driver import Driver
from minispark.logger import log_driver
from minispark.partition import split_em_partitions
from minispark.rdd import RDD


class MiniSparkContext:
    def __init__(
        self, num_workers: int = 4, failure_probability: float = 0.0
    ) -> None:
        if num_workers < 1:
            raise ValueError("num_workers deve ser >= 1")
        self.num_workers = num_workers
        self.driver = Driver(
            num_workers, failure_probability=failure_probability
        )
        self.scheduler = DAGScheduler(self.driver)
        log_driver(
            f"contexto iniciado com {num_workers} workers "
            f"(failure_probability={failure_probability:.2f})"
        )

    # ---------- criação de RDDs-fonte ----------

    def parallelize(
        self,
        data: Iterable[Any],
        num_partitions: Optional[int] = None,
    ) -> RDD:
        if num_partitions is None:
            num_partitions = self.num_workers
        materializado = list(data)
        partitions = split_em_partitions(materializado, num_partitions)
        log_driver(
            f"parallelize criou RDD com {len(materializado):,} elementos "
            f"em {num_partitions} partições"
        )
        return RDD(
            context=self,
            partitions=partitions,
            num_partitions=num_partitions,
            parent=None,
            operation="parallelize",
            op_func=None,
        )

    def textFile(
        self, path: str, num_partitions: Optional[int] = None
    ) -> RDD:
        """Lê arquivo de texto e cria um RDD onde cada elemento é uma linha."""
        if num_partitions is None:
            num_partitions = self.num_workers
        with open(path, "r", encoding="utf-8") as f:
            linhas = [linha.rstrip("\n") for linha in f]
        log_driver(
            f"textFile carregou {len(linhas):,} linhas de {path}"
        )
        partitions = split_em_partitions(linhas, num_partitions)
        return RDD(
            context=self,
            partitions=partitions,
            num_partitions=num_partitions,
            parent=None,
            operation="textFile",
            op_func=None,
        )

    def readCSV(
        self,
        path: str,
        num_partitions: Optional[int] = None,
        has_header: bool = True,
        delimiter: str = ";",
        encoding: str = "utf-8",
    ) -> RDD:
        """Lê CSV e cria um RDD de `dict`s (chave = nome da coluna).

        Essencial para o caso de uso do ENEM. Note que o arquivo é lido
        inteiramente no driver e então particionado em memória — para
        datasets bem maiores valeria fazer leitura particionada por offset.
        """
        if num_partitions is None:
            num_partitions = self.num_workers

        registros: list[dict] = []
        with open(path, "r", encoding=encoding, newline="") as f:
            reader = csv.reader(f, delimiter=delimiter)
            if has_header:
                colunas = next(reader)
            else:
                primeira = next(reader)
                colunas = [f"col_{i}" for i in range(len(primeira))]
                registros.append(dict(zip(colunas, primeira)))
            for linha in reader:
                if len(linha) == len(colunas):
                    registros.append(dict(zip(colunas, linha)))

        log_driver(
            f"readCSV carregou {len(registros):,} registros de {path}  "
            f"(colunas: {', '.join(colunas[:5])}{'…' if len(colunas) > 5 else ''})"
        )
        partitions = split_em_partitions(registros, num_partitions)
        return RDD(
            context=self,
            partitions=partitions,
            num_partitions=num_partitions,
            parent=None,
            operation="readCSV",
            op_func=None,
        )

    # ---------- encerramento ----------

    def stop(self) -> None:
        log_driver("encerrando contexto e desligando workers…")
        self.driver.stop()
