"""Exemplo 02 — Nota média de Matemática por UF (ENEM 2023).

Pipeline canônico do Spark sobre um caso de uso real-ish:

    readCSV → filter → map (pré-shuffle k-v) → reduceByKey → map (média)
            → collect → sort no driver

Conceitos exibidos:
- Lazy evaluation com pipeline longo.
- Shuffle (`reduceByKey`) — observe o DAG impresso: dois stages.
- 100k registros particionados em 4 blocos, cada um processado por um
  worker diferente em paralelo (PIDs e cores distintas nos logs).

Pré-requisito: `dados/enem_amostra.csv` deve existir. Gere com:
    python scripts/gerar_amostra_sintetica.py

Para rodar:
    python exemplos/02_enem_notas_por_uf.py
"""

from __future__ import annotations

import os
import sys
import time

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

from minispark import MiniSparkContext  # noqa: E402

CSV = os.path.join(RAIZ, "dados", "enem_amostra.csv")


def main() -> None:
    if not os.path.exists(CSV):
        print(f"❌ Arquivo {CSV} não encontrado.")
        print("   Gere a amostra primeiro:")
        print("     python scripts/gerar_amostra_sintetica.py")
        sys.exit(1)

    sc = MiniSparkContext(num_workers=4)
    try:
        rdd = sc.readCSV(CSV, num_partitions=4)

        notas_por_uf = (
            rdd
            .filter(lambda r: r["NU_NOTA_MT"] not in ("", None))
            .map(lambda r: (r["SG_UF_PROVA"], (float(r["NU_NOTA_MT"]), 1)))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .map(lambda kv: (kv[0], kv[1][0] / kv[1][1]))
        )

        t0 = time.time()
        resultado = notas_por_uf.collect()
        elapsed = time.time() - t0
        ranking = sorted(resultado, key=lambda x: -x[1])

        print()
        print(
            f"✓ Pipeline concluído em {elapsed:.2f}s "
            f"— {len(resultado)} UFs apuradas."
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
