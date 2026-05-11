# minispark

Simulação didática do Apache Spark, escrita em Python puro para um
trabalho acadêmico de Big Data. Não é para produção — o objetivo é
**mostrar como o Spark funciona por dentro** (RDDs, DAGs, paralelismo
entre processos, fault tolerance via lineage) construindo cada peça do
zero, em Python puro, sem `pyspark` / `dask` / `ray`.

A engine é exercitada numa demonstração ao vivo de 10 minutos que
processa os **Microdados do ENEM 2023** (INEP).

## Restrições autoimpostas

- **Sem** `pyspark`, `dask`, `ray` ou qualquer framework distribuído pronto.
- Apenas Python puro + `multiprocessing` para o paralelismo real.
- `cloudpickle` apenas para serializar lambdas entre processos no Windows
  (o `pickle` padrão não dá conta).
- `pandas` / `matplotlib` somente para visualizar resultados finais agregados.

## Estrutura

```
spark/
├── minispark/                     # a engine
│   ├── __init__.py
│   ├── context.py                 # MiniSparkContext (entry point)
│   ├── rdd.py                     # RDD: transformações lazy + ações
│   ├── dag.py                     # DAGScheduler (stages + shuffles)
│   ├── executor.py                # Worker em processo separado
│   ├── driver.py                  # Coordenador + fault tolerance
│   ├── partition.py               # Split balanceado + hash partition
│   ├── fault_tolerance.py         # kill_worker_after para a demo
│   └── logger.py                  # Logs coloridos com Rich
├── exemplos/
│   ├── 01_wordcount.py            # Hello World do Spark
│   ├── 02_enem_notas_por_uf.py    # ENEM: nota por UF
│   ├── 03_enem_perfil_socio.py    # ENEM: renda × desempenho + gráfico
│   └── 04_enem_fault_tolerance.py # ENEM com worker que morre
├── scripts/
│   ├── gerar_amostra_sintetica.py # gera amostra fake (sem download)
│   ├── download_enem.py           # baixa microdados reais do INEP
│   └── preparar_amostra.py        # extrai amostra de 100k do CSV real
├── tests/                         # pytest — 33 testes
│   ├── conftest.py
│   ├── test_rdd.py
│   ├── test_dag.py
│   └── test_executor.py
├── dados/                         # CSVs (não versionados)
├── apresentacao/
│   ├── roteiro_demo.md            # roteiro de 10 minutos da demo
│   └── grafico_renda_x_nota.png   # gráfico gerado pelo exemplo 03
├── requirements.txt
├── .gitignore
└── README.md
```

## Como rodar a demo (passo a passo)

```powershell
# 1. Ambiente virtual + dependências
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Amostra do ENEM (sintética, ~3 segundos)
python scripts\gerar_amostra_sintetica.py

# 3. Demonstração — 4 exemplos em sequência
python exemplos\01_wordcount.py             # ~1 s
python exemplos\02_enem_notas_por_uf.py     # ~1 s, ranking de UFs
python exemplos\03_enem_perfil_socio.py     # ~1 s + gera PNG
python exemplos\04_enem_fault_tolerance.py  # ~1,5 s, kill + recovery
```

No Linux / macOS, troque `\` por `/` e `Activate.ps1` por
`source .venv/bin/activate`. **Python 3.10+ é necessário** (testado em 3.14).

## Conceitos demonstrados

| Conceito                            | Onde aparece                                                                  |
| ----------------------------------- | ----------------------------------------------------------------------------- |
| **Lazy evaluation**                 | `RDD.map` / `filter` retornam novo RDD sem executar — só `collect()` dispara. |
| **Lineage**                         | `RDD.toDebugString()` imprime a árvore de origens — base do fault tolerance.  |
| **Particionamento**                 | `MiniSparkContext.parallelize(data, num_partitions=N)`                        |
| **Paralelismo entre processos**     | `multiprocessing.Process` por worker, PIDs distintos nos logs.                |
| **DAGScheduler / stages**           | `dag.py` quebra o pipeline em stages nos pontos de shuffle.                   |
| **Shuffle por hash da chave**       | `reduceByKey` / `groupByKey` redistribuem pares `(k, v)` antes de agregar.    |
| **Stage fusion**                    | Várias `map`/`filter` consecutivas viram um único stage no driver.            |
| **Fault tolerance via lineage**     | Worker morto → driver detecta → recomputa partição perdida.                   |

## API suportada

| Transformações (lazy)              | Ações                              | Criação de RDD          |
| ---------------------------------- | ---------------------------------- | ----------------------- |
| `map(f)`                           | `collect()`                        | `parallelize(data, …)`  |
| `filter(p)`                        | `count()`                          | `textFile(path, …)`     |
| `flatMap(f)`                       | `take(n)`                          | `readCSV(path, …)`      |
| `distinct()`                       | `first()`                          |                         |
| `reduceByKey(f)` *(shuffle)*       | `reduce(f)`                        |                         |
| `groupByKey()` *(shuffle)*         | `countByKey()`                     |                         |

## Testes

```powershell
python -m pytest tests/ -v
```

33 testes, ~4 segundos. Cobre transformações, ações, lineage,
particionamento e a montagem de stages do DAGScheduler.

## Roadmap

- [x] **Fase 1** — RDD com `parallelize / map / filter / collect`, lineage, execução sequencial
- [x] **Fase 2** — paralelismo real com `multiprocessing` + logger colorido (Rich)
- [x] **Fase 3** — DAGScheduler com visualização ASCII do grafo + stage fusion
- [x] **Fase 4** — `flatMap`, `reduceByKey`, `groupByKey`, `distinct`, ações, `readCSV`
- [x] **Fase 5** — exemplos 02 e 03 com Microdados do ENEM 2023
- [x] **Fase 6** — fault tolerance: morte de worker + recuperação via lineage (exemplo 04)
