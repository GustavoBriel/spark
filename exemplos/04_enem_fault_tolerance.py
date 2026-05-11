"""Exemplo 04 — Fault tolerance: matar worker durante o job (clímax da demo).

Roda a mesma análise do exemplo 02 (nota média de Matemática por UF),
mas programa um `kill_random_worker()` para acontecer um pouco depois do
`collect()` ser disparado. O sistema:

1. Detecta o worker morto via `Process.is_alive()`.
2. Identifica as partições que estavam atribuídas a esse worker.
3. Sobe um novo worker e re-submete as partições perdidas — recomputando
   o que foi perdido a partir da lineage do RDD-fonte.
4. Conclui o job com resultado IDÊNTICO ao do exemplo 02.

É a demonstração explícita do princípio "a lineage permite reconstruir o
trabalho perdido", base do fault tolerance no Spark real.

Pré-requisito: `dados/enem_amostra.csv`.

Para rodar:
    python exemplos/04_enem_fault_tolerance.py
"""

from __future__ import annotations

import os
import sys
import time

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

from minispark import MiniSparkContext, kill_worker_after  # noqa: E402

CSV = os.path.join(RAIZ, "dados", "enem_amostra.csv")
DELAY_KILL_SEG = 0.3  # tempo até o kill — escolhido para cair no meio do stage 0


def trabalho_pesado_didatico(r):
    """Trabalho artificial CPU-bound, com propósito didático.

    O ponto deste exemplo é VER a engine detectar uma partição perdida e
    recomputá-la via lineage. Para isso, cada partição precisa durar o
    suficiente para que `kill_random_worker()` caia DURANTE o
    processamento, não antes nem depois. Em pipelines reais (parsing
    complexo, joins, agregações múltiplas) o trabalho seria pesado
    naturalmente — aqui forçamos um pouco de CPU por registro.
    """
    _ = sum(i * i for i in range(500))
    return r


def main() -> None:
    if not os.path.exists(CSV):
        print(f"❌ Arquivo {CSV} não encontrado.")
        print("   Gere a amostra primeiro:")
        print("     python scripts/gerar_amostra_sintetica.py")
        sys.exit(1)

    sc = MiniSparkContext(num_workers=4)
    try:
        # Mais partições (8 com 4 workers) dão mais trabalho serializável e
        # aumentam a chance do kill cair no meio do processamento, em vez
        # de depois que o stage já terminou.
        rdd = sc.readCSV(CSV, num_partitions=8)

        notas_por_uf = (
            rdd
            # `trabalho_pesado_didatico` é artificial — só para o kill cair
            # no meio do processamento; ver a docstring acima.
            .map(trabalho_pesado_didatico)
            .filter(lambda r: r["NU_NOTA_MT"] not in ("", None))
            .map(lambda r: (r["SG_UF_PROVA"], (float(r["NU_NOTA_MT"]), 1)))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .map(lambda kv: (kv[0], kv[1][0] / kv[1][1]))
        )

        print()
        print(
            f"💣 kill_random_worker() agendado para {DELAY_KILL_SEG}s "
            f"após o início do job…"
        )
        print()

        kill_worker_after(sc.driver, DELAY_KILL_SEG)

        t0 = time.time()
        resultado = notas_por_uf.collect()
        elapsed = time.time() - t0
        ranking = sorted(resultado, key=lambda x: -x[1])

        print()
        print(
            f"✅ Job concluído APESAR da falha em {elapsed:.2f}s — "
            f"a engine se recuperou via lineage."
        )
        print()
        print("Ranking de UFs por nota média de Matemática (ENEM 2023):")
        print(f"{'#':>3}  {'UF':<3}  {'Média Mat.':>10}")
        print("-" * 24)
        for i, (uf, media) in enumerate(ranking, 1):
            print(f"{i:>3}  {uf:<3}  {media:>10.2f}")
    finally:
        sc.stop()


if __name__ == "__main__":
    main()
