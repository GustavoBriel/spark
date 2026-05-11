"""Testes unitários do RDD — transformações, ações e lineage."""

from __future__ import annotations

import pytest


def test_parallelize_collect(sc):
    rdd = sc.parallelize([1, 2, 3, 4, 5], num_partitions=2)
    assert sorted(rdd.collect()) == [1, 2, 3, 4, 5]


def test_lazy_evaluation(sc):
    """Transformações não disparam execução — só ações."""

    def boom(x):
        raise RuntimeError("não deveria ser chamada antes da ação")

    rdd = sc.parallelize([1, 2, 3], num_partitions=2)
    novo = rdd.map(boom)  # não pode crashar — é lazy
    assert novo.id != rdd.id
    assert novo.parent is rdd
    assert novo.operation == "map"


def test_map(sc):
    rdd = sc.parallelize([1, 2, 3, 4, 5], num_partitions=2)
    assert sorted(rdd.map(lambda x: x * 2).collect()) == [2, 4, 6, 8, 10]


def test_filter(sc):
    rdd = sc.parallelize(range(1, 7), num_partitions=3)
    assert sorted(rdd.filter(lambda x: x % 2 == 0).collect()) == [2, 4, 6]


def test_flatMap(sc):
    rdd = sc.parallelize(["um dois", "três quatro"], num_partitions=2)
    assert sorted(rdd.flatMap(lambda s: s.split()).collect()) == [
        "dois", "quatro", "três", "um",
    ]


def test_reduceByKey(sc):
    rdd = sc.parallelize(
        [("a", 1), ("b", 2), ("a", 3), ("b", 4), ("a", 5)],
        num_partitions=2,
    )
    assert dict(rdd.reduceByKey(lambda x, y: x + y).collect()) == {
        "a": 9,
        "b": 6,
    }


def test_groupByKey(sc):
    rdd = sc.parallelize(
        [("a", 1), ("b", 2), ("a", 3), ("b", 4)], num_partitions=2
    )
    grupos = dict(rdd.groupByKey().collect())
    assert sorted(grupos["a"]) == [1, 3]
    assert sorted(grupos["b"]) == [2, 4]


def test_count(sc):
    assert sc.parallelize(range(100), num_partitions=4).count() == 100


def test_take(sc):
    rdd = sc.parallelize(range(10), num_partitions=2)
    assert len(rdd.take(3)) == 3
    assert len(rdd.take(50)) == 10  # pediu mais do que tem


def test_first(sc):
    rdd = sc.parallelize([42, 1, 2], num_partitions=2)
    assert rdd.first() in {42, 1, 2}


def test_reduce(sc):
    rdd = sc.parallelize([1, 2, 3, 4, 5], num_partitions=2)
    assert rdd.reduce(lambda a, b: a + b) == 15


def test_countByKey(sc):
    rdd = sc.parallelize(
        [("a", 1), ("b", 2), ("a", 3)], num_partitions=2
    )
    assert rdd.countByKey() == {"a": 2, "b": 1}


def test_lineage_has_full_chain(sc):
    rdd = (
        sc.parallelize([1], num_partitions=1)
        .map(lambda x: x)
        .filter(lambda x: True)
        .map(lambda x: x)
    )
    chain = rdd.lineage()
    assert len(chain) == 4
    assert chain[0].operation == "parallelize"
    assert [r.operation for r in chain[1:]] == ["map", "filter", "map"]


def test_toDebugString_contains_ops(sc):
    rdd = (
        sc.parallelize([1, 2], num_partitions=2)
        .map(lambda x: x)
        .filter(lambda x: True)
    )
    s = rdd.toDebugString()
    assert "parallelize" in s
    assert "map" in s
    assert "filter" in s


def test_pipeline_completo_estilo_enem(sc):
    """Pipeline filter → map → reduceByKey → map, simulando o exemplo 02."""
    dados = [
        {"uf": "SP", "nota": "500"},
        {"uf": "SP", "nota": "600"},
        {"uf": "RJ", "nota": "550"},
        {"uf": "RJ", "nota": "450"},
        {"uf": "MG", "nota": ""},   # filtrar
    ]
    rdd = sc.parallelize(dados, num_partitions=2)
    medias = (
        rdd
        .filter(lambda r: r["nota"] != "")
        .map(lambda r: (r["uf"], (float(r["nota"]), 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (kv[0], kv[1][0] / kv[1][1]))
    )
    resultado = dict(medias.collect())
    assert resultado == {"SP": 550.0, "RJ": 500.0}
