"""Cria amostra de 100k linhas a partir dos Microdados do ENEM 2023 reais.

Filtra:
- apenas participantes presentes em TODAS as 4 provas
  (`TP_PRESENCA_CN == TP_PRESENCA_CH == TP_PRESENCA_LC == TP_PRESENCA_MT == 1`);
- linhas com todas as 5 notas (CN/CH/LC/MT/REDACAO) preenchidas.

Mantém só as colunas usadas pelos exemplos. Salva em
`dados/enem_amostra.csv` com `;` como separador e encoding UTF-8.

Pré-requisito: ter rodado `scripts/download_enem.py` antes.

Para rodar:
    python scripts/preparar_amostra.py
"""

from __future__ import annotations

import os
import sys

for _s in (sys.stdout, sys.stderr):
    if hasattr(_s, "reconfigure"):
        try:
            _s.reconfigure(encoding="utf-8")
        except Exception:
            pass

import pandas as pd  # noqa: E402

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ENTRADA = os.path.join(RAIZ, "dados", "MICRODADOS_ENEM_2023.csv")
SAIDA = os.path.join(RAIZ, "dados", "enem_amostra.csv")

TAMANHO_AMOSTRA = 100_000
SEED = 42

COLUNAS_USADAS = [
    "NU_INSCRICAO", "SG_UF_PROVA", "TP_SEXO", "TP_COR_RACA", "TP_ESCOLA",
    "NU_NOTA_CN", "NU_NOTA_CH", "NU_NOTA_LC", "NU_NOTA_MT", "NU_NOTA_REDACAO",
    "Q001", "Q002", "Q006",
    # presenças — usadas só para filtrar, removidas no final
    "TP_PRESENCA_CN", "TP_PRESENCA_CH", "TP_PRESENCA_LC", "TP_PRESENCA_MT",
]


def main() -> None:
    if not os.path.exists(ENTRADA):
        print(f"❌ Arquivo {ENTRADA} não encontrado.")
        print("   Baixe primeiro:")
        print("     python scripts/download_enem.py")
        sys.exit(1)

    print(f"Lendo {ENTRADA}…  (pode levar alguns minutos)")
    df = pd.read_csv(
        ENTRADA,
        sep=";",
        encoding="latin-1",  # microdados do INEP vêm em latin-1
        usecols=COLUNAS_USADAS,
        low_memory=False,
    )
    print(f"  {len(df):,} linhas brutas carregadas")

    df = df[
        (df["TP_PRESENCA_CN"] == 1)
        & (df["TP_PRESENCA_CH"] == 1)
        & (df["TP_PRESENCA_LC"] == 1)
        & (df["TP_PRESENCA_MT"] == 1)
    ]
    print(f"  {len(df):,} linhas após filtro de presença nas 4 provas")

    df = df.dropna(
        subset=[
            "NU_NOTA_CN",
            "NU_NOTA_CH",
            "NU_NOTA_LC",
            "NU_NOTA_MT",
            "NU_NOTA_REDACAO",
        ]
    )
    print(f"  {len(df):,} linhas após dropna nas 5 notas")

    if len(df) > TAMANHO_AMOSTRA:
        df = df.sample(n=TAMANHO_AMOSTRA, random_state=SEED)
    print(f"  {len(df):,} linhas após amostragem (seed={SEED})")

    colunas_finais = [c for c in COLUNAS_USADAS if not c.startswith("TP_PRESENCA_")]
    df = df[colunas_finais]

    df.to_csv(SAIDA, sep=";", encoding="utf-8", index=False)
    tamanho_mb = os.path.getsize(SAIDA) / (1024**2)
    print(f"\n✓ Amostra salva em: {SAIDA}")
    print(f"  Tamanho: {tamanho_mb:.1f} MB")
    print(f"  Linhas:  {len(df):,}")
    print(f"  Seed:    {SEED}")
    print()
    print("Pronto. Pode rodar os exemplos:")
    print("  python exemplos/02_enem_notas_por_uf.py")


if __name__ == "__main__":
    main()
