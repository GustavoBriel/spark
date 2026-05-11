"""Exemplo 01 — WordCount.

Hello-world do Spark. Demonstra o pipeline canônico:

    parallelize → flatMap → filter → map → reduceByKey → collect

Conceitos exibidos pela demo:
- Lazy evaluation: o pipeline NÃO executa até o `collect()` no fim.
- Lineage: cada transformação cria um novo RDD que aponta para o pai.
- Particionamento: a lista de linhas é dividida em N blocos.
- Paralelismo entre processos: cada partição é processada por um worker
  diferente (PID distinto, cor distinta nos logs).
- DAGScheduler: a operação de shuffle (`reduceByKey`) parte o job em
  stages; os stages aparecem no DAG impresso antes da execução.

Para rodar:
    python exemplos/01_wordcount.py
"""

from __future__ import annotations

import os
import sys

# Permite rodar diretamente sem precisar instalar o pacote.
RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

from minispark import MiniSparkContext  # noqa: E402


LINHAS = [
    "A engenharia de dados moderna nasceu da necessidade de processar",
    "volumes que não cabem em uma única máquina. O Apache Spark é uma",
    "das ferramentas que popularizou esse modelo de processamento",
    "distribuído. RDDs são o coração do Spark. RDDs são coleções",
    "imutáveis, particionadas e tolerantes a falhas. RDDs permitem que",
    "cada partição seja processada em paralelo por um worker diferente.",
    "A lineage de um RDD é o registro das transformações que o",
    "produziram a partir dos dados-fonte. A lineage permite ao Spark",
    "recomputar partições perdidas quando um worker morre. Esse",
    "mecanismo é o que damos o nome de fault tolerance. Sem lineage",
    "não há fault tolerance. Sem fault tolerance não há processamento",
    "distribuído confiável. RDDs, lineage e fault tolerance: o tripé.",
]

STOPWORDS = {
    "a", "o", "as", "os", "um", "uma", "uns", "umas",
    "de", "do", "da", "dos", "das",
    "em", "no", "na", "nos", "nas",
    "e", "ou", "que", "se", "por", "para", "com",
    "é", "são", "foi", "ser", "há", "não",
    "ao", "à", "aos", "às",
}


def main() -> None:
    sc = MiniSparkContext(num_workers=4)
    try:
        linhas_rdd = sc.parallelize(LINHAS, num_partitions=4)

        contagem = (
            linhas_rdd
            .flatMap(lambda linha: linha.lower().split())
            .map(lambda w: w.strip(".,!?;:()\"'"))
            .filter(lambda w: w != "" and w not in STOPWORDS)
            .map(lambda w: (w, 1))
            .reduceByKey(lambda a, b: a + b)
        )

        resultado = contagem.collect()
        resultado.sort(key=lambda kv: (-kv[1], kv[0]))

        print()
        print(f"Vocabulário: {len(resultado)} palavras distintas.")
        print("Contagem (top 15):")
        largura = max(len(p) for p, _ in resultado[:15])
        for palavra, c in resultado[:15]:
            print(f"  {palavra:<{largura}}  {c}")
    finally:
        sc.stop()


if __name__ == "__main__":
    main()
