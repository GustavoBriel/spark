"""Testes do DAGScheduler — quebra em stages e detecção de shuffles."""

from __future__ import annotations

from minispark.dag import SHUFFLE_OPS


def test_shuffle_ops_constants():
    assert "reduceByKey" in SHUFFLE_OPS
    assert "groupByKey" in SHUFFLE_OPS
    assert "map" not in SHUFFLE_OPS
    assert "filter" not in SHUFFLE_OPS
    assert "flatMap" not in SHUFFLE_OPS


def test_single_stage_quando_so_tem_maps(sc):
    rdd = (
        sc.parallelize([1, 2], num_partitions=2)
        .map(lambda x: x)
        .filter(lambda x: True)
        .map(lambda x: x + 1)
    )
    stages = sc.scheduler.build_stages(rdd)
    assert len(stages) == 1
    assert not stages[0].is_shuffle
    # 3 ops fundidas no mesmo stage
    assert len(stages[0].ops) == 3


def test_shuffle_isolado_sem_ops_antes(sc):
    rdd = sc.parallelize(
        [("a", 1), ("a", 2), ("b", 3)], num_partitions=2
    ).reduceByKey(lambda a, b: a + b)
    stages = sc.scheduler.build_stages(rdd)
    assert len(stages) == 1
    assert stages[0].is_shuffle
    assert stages[0].shuffle_op == "reduceByKey"


def test_tres_stages_map_shuffle_map(sc):
    rdd = (
        sc.parallelize([("a", 1), ("a", 2), ("b", 3)], num_partitions=2)
        .map(lambda kv: (kv[0], kv[1] * 2))
        .reduceByKey(lambda a, b: a + b)
        .map(lambda kv: (kv[0], kv[1] + 10))
    )
    stages = sc.scheduler.build_stages(rdd)
    assert len(stages) == 3
    assert not stages[0].is_shuffle  # map
    assert stages[1].is_shuffle      # reduceByKey
    assert not stages[2].is_shuffle  # map


def test_dois_shuffles_consecutivos(sc):
    rdd = (
        sc.parallelize([("a", 1), ("a", 2), ("b", 3)], num_partitions=2)
        .reduceByKey(lambda a, b: a + b)
        .groupByKey()
    )
    stages = sc.scheduler.build_stages(rdd)
    assert sum(1 for s in stages if s.is_shuffle) == 2
