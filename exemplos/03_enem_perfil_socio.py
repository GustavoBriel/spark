"""Exemplo 03 — Perfil socioeconômico: renda × desempenho (ENEM 2023).

Pipeline:
- Para cada participante, calcula a média das 5 notas (CN, CH, LC, MT, REDACAO).
- Agrega a média por faixa de renda familiar (Q006: A = sem renda, Q = mais
  de 20 SM).
- Coleta o resultado no driver e gera um gráfico de barras.

Insight social (a destacar na demo): o gráfico mostra com clareza a
correlação positiva entre renda familiar e desempenho no ENEM, abrindo
espaço para discussão sobre desigualdade educacional.

Pré-requisito: `dados/enem_amostra.csv`.

Para rodar:
    python exemplos/03_enem_perfil_socio.py
"""

from __future__ import annotations

import os
import sys
import time

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

import matplotlib  # noqa: E402

matplotlib.use("Agg")  # backend sem GUI — só salva PNG
import matplotlib.pyplot as plt  # noqa: E402

from minispark import MiniSparkContext  # noqa: E402

CSV = os.path.join(RAIZ, "dados", "enem_amostra.csv")
GRAFICO = os.path.join(RAIZ, "apresentacao", "grafico_renda_x_nota.png")
NOTA_COLUNAS = (
    "NU_NOTA_CN",
    "NU_NOTA_CH",
    "NU_NOTA_LC",
    "NU_NOTA_MT",
    "NU_NOTA_REDACAO",
)


def media_5_notas(r):
    try:
        valores = [float(r[c]) for c in NOTA_COLUNAS]
    except (ValueError, KeyError):
        return None
    if any(v < 0 for v in valores):
        return None
    return sum(valores) / len(valores)


def main() -> None:
    if not os.path.exists(CSV):
        print(f"❌ Arquivo {CSV} não encontrado.")
        print("   Gere a amostra primeiro:")
        print("     python scripts/gerar_amostra_sintetica.py")
        sys.exit(1)

    sc = MiniSparkContext(num_workers=4)
    try:
        rdd = sc.readCSV(CSV, num_partitions=4)

        media_por_renda = (
            rdd
            .map(lambda r: (r["Q006"], media_5_notas(r)))
            .filter(lambda kv: kv[1] is not None and kv[0] != "")
            .map(lambda kv: (kv[0], (kv[1], 1)))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .map(lambda kv: (kv[0], kv[1][0] / kv[1][1]))
        )

        t0 = time.time()
        resultado = media_por_renda.collect()
        elapsed = time.time() - t0
        resultado.sort(key=lambda x: x[0])

        print()
        print(
            f"✓ Pipeline concluído em {elapsed:.2f}s "
            f"— {len(resultado)} faixas de renda apuradas."
        )
        print()
        print("Nota média geral por faixa de renda Q006:")
        print(f"  {'Faixa':<6} {'Média':>8}")
        for faixa, media in resultado:
            print(f"  {faixa:<6} {media:>8.2f}")

        _gerar_grafico(resultado)
        print(f"\n✓ Gráfico salvo em: {GRAFICO}")
    finally:
        sc.stop()


def _gerar_grafico(dados: list[tuple[str, float]]) -> None:
    faixas = [d[0] for d in dados]
    medias = [d[1] for d in dados]
    os.makedirs(os.path.dirname(GRAFICO), exist_ok=True)

    plt.figure(figsize=(11, 6))
    barras = plt.bar(faixas, medias, color="steelblue", edgecolor="white")
    plt.xlabel(
        "Faixa de renda familiar — Q006 (A = nenhuma, Q = mais de 20 SM)"
    )
    plt.ylabel("Nota média das 5 provas")
    plt.title(
        "ENEM 2023 — Desigualdade educacional por faixa de renda familiar\n"
        "(amostra de 100.000 inscritos, processada pelo minispark)"
    )
    plt.ylim(min(medias) * 0.93, max(medias) * 1.04)
    plt.grid(axis="y", alpha=0.3)
    for barra, valor in zip(barras, medias):
        plt.text(
            barra.get_x() + barra.get_width() / 2,
            barra.get_height() + 2,
            f"{valor:.0f}",
            ha="center",
            fontsize=8,
        )
    plt.tight_layout()
    plt.savefig(GRAFICO, dpi=120)
    plt.close()


if __name__ == "__main__":
    main()
