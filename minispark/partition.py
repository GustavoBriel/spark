"""Utilitários de particionamento."""

from __future__ import annotations

from typing import Any


def split_em_partitions(data: list[Any], n: int) -> list[list[Any]]:
    """Divide `data` em `n` partições com tamanhos o mais balanceados possível.

    Se `len(data) % n != 0`, as primeiras `resto` partições recebem um
    elemento a mais que as últimas.
    """
    if n < 1:
        raise ValueError("num_partitions deve ser >= 1")
    total = len(data)
    base, resto = divmod(total, n)
    partitions: list[list[Any]] = []
    cursor = 0
    for i in range(n):
        tamanho = base + (1 if i < resto else 0)
        partitions.append(data[cursor : cursor + tamanho])
        cursor += tamanho
    return partitions


def hash_partition(
    pairs: list[tuple], num_partitions: int
) -> list[list[tuple]]:
    """Redistribui pares (k, v) em `num_partitions` baseado em `hash(k)`.

    Invariante crítica para `reduceByKey` / `groupByKey`: todas as
    ocorrências de uma mesma chave caem na mesma partição-destino.
    """
    if num_partitions < 1:
        raise ValueError("num_partitions deve ser >= 1")
    buckets: list[list[tuple]] = [[] for _ in range(num_partitions)]
    for kv in pairs:
        k = kv[0]
        idx = hash(k) % num_partitions
        buckets[idx].append(kv)
    return buckets
