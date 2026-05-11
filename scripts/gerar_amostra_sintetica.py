"""Gera dados sintéticos com o mesmo schema dos Microdados do ENEM 2023.

Use este script quando você NÃO quer baixar os 700MB do site do INEP. Os
dados sintéticos respeitam o schema usado pelos exemplos (ver `escopo.md`)
e os padrões agregados (médias por UF, correlação renda × nota) são
plausíveis o suficiente para a demonstração didática parecer real.

Saída: `dados/enem_amostra.csv` com 100.000 linhas, `;` como separador,
encoding UTF-8 — exatamente o formato esperado por `readCSV` no exemplos.

Para rodar:
    python scripts/gerar_amostra_sintetica.py
"""

from __future__ import annotations

import csv
import os
import random
import sys
import time

# No Windows o console default é cp1252 e quebra com emojis e acentos no
# stdout/stderr. Forçamos UTF-8 antes de qualquer print.
for _s in (sys.stdout, sys.stderr):
    if hasattr(_s, "reconfigure"):
        try:
            _s.reconfigure(encoding="utf-8")
        except Exception:
            pass

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAIDA = os.path.join(RAIZ, "dados", "enem_amostra.csv")

random.seed(42)  # reprodutibilidade

# (UF, peso_populacional, viés_de_nota) — viés é aplicado à média base 500
UFS = [
    ("SP", 22.0, +35),
    ("MG", 11.0, +15),
    ("RJ", 8.5, +10),
    ("BA", 7.0, -10),
    ("PR", 6.0, +25),
    ("RS", 5.5, +30),
    ("PE", 5.5, -10),
    ("CE", 5.5, -5),
    ("PA", 5.5, -25),
    ("SC", 4.0, +30),
    ("MA", 3.5, -30),
    ("GO", 3.5, +5),
    ("AM", 3.0, -20),
    ("ES", 2.5, +10),
    ("PB", 2.5, -10),
    ("RN", 2.0, -5),
    ("MT", 2.0, +10),
    ("AL", 2.0, -20),
    ("PI", 2.0, -25),
    ("DF", 1.5, +45),
    ("MS", 1.5, +10),
    ("SE", 1.2, -15),
    ("RO", 1.2, -10),
    ("TO", 0.8, -15),
    ("AC", 0.5, -20),
    ("AP", 0.5, -25),
    ("RR", 0.4, -20),
]

# (Q006, peso, viés) — Q006 = faixa de renda familiar
# Distribuição enviesada para faixas baixas, com forte correlação renda × nota
RENDAS = [
    ("A", 12.0, -55),  # Nenhuma renda
    ("B", 22.0, -40),  # Até 1 SM
    ("C", 18.0, -25),
    ("D", 12.0, -10),
    ("E", 9.0,  0),
    ("F", 7.0,  +10),
    ("G", 5.0,  +18),
    ("H", 4.0,  +25),
    ("I", 3.0,  +32),
    ("J", 2.5,  +38),
    ("K", 2.0,  +45),
    ("L", 1.5,  +52),
    ("M", 1.0,  +58),
    ("N", 0.6,  +64),
    ("O", 0.5,  +70),
    ("P", 0.3,  +78),
    ("Q", 0.2,  +85),
]

# TP_ESCOLA: 1 = não respondeu, 2 = pública, 3 = privada
ESCOLAS = [("2", 65.0, -15), ("3", 25.0, +30), ("1", 10.0, 0)]

ESCOLARIDADES = list("ABCDEFGH")  # Q001/Q002


def amostrar(opcoes: list[tuple[str, float, int]]) -> tuple[str, int]:
    pesos = [p for _, p, _ in opcoes]
    escolhida = random.choices(opcoes, weights=pesos, k=1)[0]
    return escolhida[0], escolhida[2]


def _clamp(v: float, lo: float = 0.0, hi: float = 1000.0) -> float:
    return max(lo, min(hi, v))


def gerar_linha(i: int) -> dict[str, str]:
    uf, vies_uf = amostrar(UFS)
    renda, vies_renda = amostrar(RENDAS)
    escola, vies_escola = amostrar(ESCOLAS)
    sexo = random.choice(("M", "F"))
    raca = str(random.randint(0, 6))
    q001 = random.choice(ESCOLARIDADES)
    q002 = random.choice(ESCOLARIDADES)

    media_base = 500 + vies_uf + vies_renda + vies_escola
    notas = [round(_clamp(random.gauss(media_base, 80)), 1) for _ in range(4)]
    redacao = round(_clamp(random.gauss(media_base + 30, 160)), 1)

    return {
        "NU_INSCRICAO": f"2023{i:09d}",
        "SG_UF_PROVA": uf,
        "TP_SEXO": sexo,
        "TP_COR_RACA": raca,
        "TP_ESCOLA": escola,
        "NU_NOTA_CN": f"{notas[0]:.1f}",
        "NU_NOTA_CH": f"{notas[1]:.1f}",
        "NU_NOTA_LC": f"{notas[2]:.1f}",
        "NU_NOTA_MT": f"{notas[3]:.1f}",
        "NU_NOTA_REDACAO": f"{redacao:.1f}",
        "Q001": q001,
        "Q002": q002,
        "Q006": renda,
    }


def main(n: int = 100_000) -> None:
    os.makedirs(os.path.dirname(SAIDA), exist_ok=True)
    colunas = [
        "NU_INSCRICAO", "SG_UF_PROVA", "TP_SEXO", "TP_COR_RACA", "TP_ESCOLA",
        "NU_NOTA_CN", "NU_NOTA_CH", "NU_NOTA_LC", "NU_NOTA_MT",
        "NU_NOTA_REDACAO", "Q001", "Q002", "Q006",
    ]
    print(f"Gerando {n:,} linhas sintéticas com schema do ENEM…")
    t0 = time.time()
    with open(SAIDA, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=colunas, delimiter=";")
        writer.writeheader()
        for i in range(n):
            writer.writerow(gerar_linha(i))
            if (i + 1) % 20000 == 0:
                print(f"  {i+1:,} linhas escritas")
    tamanho_mb = os.path.getsize(SAIDA) / (1024 * 1024)
    print(f"\n✓ Amostra sintética salva em: {SAIDA}")
    print(f"  Tamanho: {tamanho_mb:.1f} MB")
    print(f"  Tempo:   {time.time() - t0:.1f}s")


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000
    main(n)
