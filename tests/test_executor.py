"""Testes diretos do executor — não envolvem multiprocessing."""

from __future__ import annotations

import pytest

from minispark.executor import _process_partition
from minispark.partition import hash_partition, split_em_partitions


# ---------- _process_partition ----------


def test_map():
    assert _process_partition(
        [1, 2, 3], [("map", lambda x: x * 2)]
    ) == [2, 4, 6]


def test_filter():
    assert _process_partition(
        [1, 2, 3, 4, 5], [("filter", lambda x: x > 2)]
    ) == [3, 4, 5]


def test_flatMap():
    assert _process_partition(
        ["a b", "c d e"], [("flatMap", lambda s: s.split())]
    ) == ["a", "b", "c", "d", "e"]


def test_distinct_preserva_ordem_da_primeira_ocorrencia():
    assert _process_partition(
        [1, 2, 2, 3, 1, 4], [("distinct", None)]
    ) == [1, 2, 3, 4]


def test_chain_filter_map():
    assert _process_partition(
        [1, 2, 3, 4, 5],
        [("filter", lambda x: x > 1), ("map", lambda x: x * 10)],
    ) == [20, 30, 40, 50]


def test_reduceByKey():
    out = _process_partition(
        [("a", 1), ("a", 2), ("b", 3), ("a", 4)],
        [("__reduceByKey", lambda x, y: x + y)],
    )
    assert dict(out) == {"a": 7, "b": 3}


def test_groupByKey():
    out = _process_partition(
        [("a", 1), ("a", 2), ("b", 3)],
        [("__groupByKey", None)],
    )
    d = dict(out)
    assert sorted(d["a"]) == [1, 2]
    assert d["b"] == [3]


def test_op_desconhecida_lança_erro():
    with pytest.raises(ValueError, match="desconhecida"):
        _process_partition([1, 2], [("blah", lambda x: x)])


# ---------- split_em_partitions ----------


def test_split_balanceado_exato():
    assert split_em_partitions([1, 2, 3, 4], 4) == [[1], [2], [3], [4]]


def test_split_com_resto():
    # 5 elementos / 2 partições: primeira recebe 1 a mais
    assert split_em_partitions([1, 2, 3, 4, 5], 2) == [[1, 2, 3], [4, 5]]


def test_split_lista_vazia():
    assert split_em_partitions([], 3) == [[], [], []]


def test_split_n_zero_levanta():
    with pytest.raises(ValueError):
        split_em_partitions([1], 0)


# ---------- hash_partition ----------


def test_hash_partition_invariante_de_chave():
    pares = [("a", 1), ("b", 2), ("a", 3), ("a", 4), ("b", 5)]
    buckets = hash_partition(pares, num_partitions=4)
    assert sum(len(b) for b in buckets) == len(pares)
    # Todas as ocorrências de 'a' caem no mesmo bucket
    buckets_com_a = [i for i, b in enumerate(buckets) if any(k == "a" for k, _ in b)]
    assert len(buckets_com_a) == 1
    # idem para 'b'
    buckets_com_b = [i for i, b in enumerate(buckets) if any(k == "b" for k, _ in b)]
    assert len(buckets_com_b) == 1
