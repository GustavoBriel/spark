# Projeto: Simulação Didática do Apache Spark em Python Puro com Caso de Uso ENEM

## Contexto
Trabalho acadêmico de Big Data. Preciso CONSTRUIR DO ZERO em Python puro uma 
simulação simplificada que represente os principais conceitos internos do 
Apache Spark (RDDs, DAGs, processamento distribuído, fault tolerance), e 
demonstrar essa simulação processando os Microdados do ENEM do INEP.

A parte teórica e os slides já estão prontos. O foco aqui é 100% no CÓDIGO 
e na DEMONSTRAÇÃO PRÁTICA AO VIVO. O código precisa ser:
- Funcional e impressionante de ver rodando
- Didático: dá pra explicar cada parte enquanto roda
- Visualmente claro: logs coloridos com timestamps mostrando workers em paralelo
- Tolerante a falhas: deve sobreviver à demonstração ao vivo

PROIBIDO usar pyspark, dask, ray ou qualquer framework de processamento 
distribuído pronto. Só Python puro + multiprocessing + pandas (apenas para 
visualização final de resultados agregados).

## Stack
- Python 3.10+
- multiprocessing (paralelismo real entre processos)
- Rich (logs coloridos bonitos para demonstração ao vivo)
- Pandas + Matplotlib (APENAS para visualizar resultados finais agregados)
- Pytest (testes unitários da engine)

## Estrutura do Projeto

projeto-spark-simulacao/
├── README.md
├── requirements.txt
├── .gitignore
├── minispark/                   # A engine "Spark" caseira
│   ├── __init__.py
│   ├── context.py               # MiniSparkContext (entry point)
│   ├── rdd.py                   # Classe RDD + transformações lazy + ações
│   ├── dag.py                   # DAGScheduler que monta e visualiza o grafo
│   ├── executor.py              # Worker em processo separado
│   ├── driver.py                # Coordena workers e coleta resultados
│   ├── partition.py             # Particionamento de dados
│   ├── fault_tolerance.py       # Simulação de falhas e recovery
│   └── logger.py                # Logs coloridos com Rich
├── exemplos/
│   ├── 01_wordcount.py          # Hello world do Spark
│   ├── 02_enem_notas_por_uf.py  # Análise de notas do ENEM
│   ├── 03_enem_perfil_socio.py  # Análise socioeconômica do ENEM
│   └── 04_enem_fault_tolerance.py  # ENEM com falha simulada de worker
├── tests/
│   ├── test_rdd.py
│   ├── test_dag.py
│   └── test_executor.py
├── scripts/
│   ├── download_enem.py         # Baixa amostra dos microdados
│   └── preparar_amostra.py      # Cria amostra de 100k linhas para demo
├── dados/
│   └── enem_amostra.csv         # Amostra dos microdados (gerada pelo script)
└── apresentacao/
    └── roteiro_demo.md          # Roteiro passo-a-passo da demonstração ao vivo

## Detalhamento dos Módulos da Engine

### minispark/rdd.py
Classe RDD com:
- Atributos: id (uuid curto), partitions (lista de listas), num_partitions, 
  parent (RDD pai ou None), operation (string descrevendo a operação), 
  context (referência ao MiniSparkContext)
- Transformações LAZY (retornam novo RDD sem executar nada):
  * map(func)
  * filter(func)
  * flatMap(func)
  * reduceByKey(func) — para RDDs de tuplas (chave, valor)
  * groupByKey() — para RDDs de tuplas
  * distinct()
  * union(other_rdd)
- AÇÕES (disparam execução via DAGScheduler):
  * collect()
  * count()
  * reduce(func)
  * take(n)
  * first()
  * countByKey() — para RDDs de tuplas
- Método __repr__ mostrando linhagem em formato de árvore
- Método toDebugString() que mostra a lineage completa do RDD

### minispark/dag.py
DAGScheduler que:
- Recebe um RDD final e percorre a lineage para trás até a fonte
- Monta um grafo direcionado acíclico (lista de stages)
- Visualiza o DAG em ASCII art ANTES de executar (importante para demo!)
- Submete os stages na ordem correta para o driver
- Exemplo de visualização desejada:

  Stage 0: textFile → flatMap → map
    ├── Partition 0 → Executor 1
    ├── Partition 1 → Executor 2
    └── Partition 2 → Executor 3
  Stage 1 (shuffle): reduceByKey
    └── Resultado agregado

### minispark/executor.py
Worker que roda como multiprocessing.Process:
- Recebe via Queue: (partition_id, partition_data, chain_of_operations)
- Aplica cada operação sequencialmente nos dados da partição
- Envia resultado via Queue de retorno
- Tem modo "instável" controlado por flag: pode falhar com probabilidade X
- Loga cada operação com PID do processo, timestamp e cor única por worker

### minispark/driver.py
Driver/Coordenador:
- Mantém pool de N executors (multiprocessing.Process)
- Distribui partições entre executors
- Coleta resultados via Queue
- Detecta workers que morreram (timeout ou exceção)
- Aciona fault_tolerance para recomputar partições perdidas

### minispark/context.py
MiniSparkContext (entry point que o usuário usa):
- __init__(num_workers=4): inicializa pool de executors
- parallelize(data, num_partitions): cria RDD a partir de lista Python
- textFile(path, num_partitions): lê arquivo e cria RDD particionado
- readCSV(path, num_partitions, has_header=True): lê CSV e cria RDD de dicts
  (essencial para a parte do ENEM!)
- stop(): encerra todos os workers

### minispark/fault_tolerance.py
- Função kill_random_worker() para simular falha durante demo
- Detecção: se um executor não retornar em N segundos OU lançar exceção
- Recovery: identifica qual partição foi perdida, sobe novo worker, 
  recomputa a partição a partir da lineage do RDD
- Log dramático mostrando: "💀 Worker X morreu! 🔄 Recomputando partição Y..."

### minispark/logger.py
Usando Rich:
- Cada worker tem uma cor fixa (worker-1 vermelho, worker-2 azul, etc.)
- Logs do driver em branco/destaque
- Formato: [HH:MM:SS] [WORKER-N PID=12345] mensagem
- Função log_dag(rdd) que imprime o DAG em árvore colorida
- Função log_stage_start(stage_id) e log_stage_end(stage_id, duration)

## Exemplos com ENEM (Núcleo da Demonstração)

### scripts/download_enem.py
Script que baixa os microdados do ENEM 2023 do site do INEP, descompacta 
e move o arquivo principal MICRODADOS_ENEM_2023.csv para dados/.
URL base: https://download.inep.gov.br/microdados/microdados_enem_2023.zip

### scripts/preparar_amostra.py
Pega o CSV completo (~3GB) e cria dados/enem_amostra.csv com:
- 100.000 linhas amostradas aleatoriamente (seed fixa para reprodutibilidade)
- Apenas as colunas que vamos usar: NU_INSCRICAO, SG_UF_PROVA, TP_SEXO, 
  TP_COR_RACA, TP_ESCOLA, NU_NOTA_CN, NU_NOTA_CH, NU_NOTA_LC, NU_NOTA_MT, 
  NU_NOTA_REDACAO, Q001, Q002, Q006
- Filtrar apenas participantes presentes em todas as provas
- Salvar com encoding UTF-8 e separador ;

### exemplos/01_wordcount.py
WordCount clássico em um texto qualquer. Serve para introduzir a engine 
antes de partir para o ENEM. Mostra DAG, paralelismo entre workers, e 
coleta final. Cerca de 20 linhas de código de usuário.

### exemplos/02_enem_notas_por_uf.py
Análise: nota média de matemática por UF, ordenada do maior pro menor.
```python
from minispark import MiniSparkContext

sc = MiniSparkContext(num_workers=4)

# Lê CSV particionado em 4 pedaços (um por worker)
rdd = sc.readCSV("dados/enem_amostra.csv", num_partitions=4)

# Pipeline lazy: filtra registros válidos, extrai (UF, nota_mt)
notas_por_uf = (
    rdd
    .filter(lambda r: r["NU_NOTA_MT"] not in ("", None))
    .map(lambda r: (r["SG_UF_PROVA"], (float(r["NU_NOTA_MT"]), 1)))
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    .map(lambda kv: (kv[0], kv[1][0] / kv[1][1]))
)

# Imprime o DAG antes de executar (efeito visual na demo)
print(notas_por_uf.toDebugString())

# Ação dispara execução paralela
resultado = notas_por_uf.collect()

# Ordena e mostra resultado final
ranking = sorted(resultado, key=lambda x: -x[1])
for uf, media in ranking:
    print(f"{uf}: {media:.2f}")

sc.stop()
```

### exemplos/03_enem_perfil_socio.py
Análise interseccional usando o questionário socioeconômico:
- Q006 = faixa de renda familiar (A a Q)
- TP_ESCOLA = tipo de escola (pública/privada)
- Calcula nota média geral (média das 5 notas) por faixa de renda
- Demonstra múltiplos estágios e shuffles
- Resultado: gráfico de barras com matplotlib mostrando correlação 
  renda × desempenho

### exemplos/04_enem_fault_tolerance.py
Mesma análise do exemplo 02, mas com fault tolerance ATIVA:
- Antes de executar, programa para matar o worker-2 após 3 segundos
- O sistema detecta a morte, identifica as partições perdidas, sobe 
  novo worker e recomputa apenas o necessário usando a lineage
- Logs dramáticos durante a demo:
  [12:34:56] [DRIVER] 💀 Worker-2 não respondeu em 5s!
  [12:34:56] [DRIVER] 🔍 Partição 1 estava sendo processada por Worker-2
  [12:34:57] [DRIVER] 🆙 Subindo novo Worker-2 (PID=54321)
  [12:34:57] [DRIVER] 🔄 Recomputando Partição 1 via lineage...
  [12:34:59] [DRIVER] ✅ Job concluído com sucesso apesar da falha
- Mostra que o resultado final é idêntico ao do exemplo 02

## Roteiro da Apresentação (apresentacao/roteiro_demo.md)

Cronograma sugerido de 10 minutos de demo:

**Minuto 0-1: Apresentar a estrutura do projeto**
- `tree minispark/` mostrando os módulos
- Abrir minispark/rdd.py e mostrar a classe RDD em ~30 segundos

**Minuto 1-3: Demo 1 - WordCount**
- Rodar `python exemplos/01_wordcount.py`
- Apontar no terminal: o DAG impresso, os workers coloridos em paralelo, 
  o resultado final
- Explicar: "isso é exatamente o que o Spark faz, mas em escala distribuída"

**Minuto 3-6: Demo 2 - ENEM Notas por UF**
- Rodar `python exemplos/02_enem_notas_por_uf.py`
- Mostrar 100k linhas sendo processadas em paralelo
- Mostrar o ranking final dos estados
- Explicar o pipeline: filter → map → reduceByKey → map

**Minuto 6-8: Demo 3 - Perfil Socioeconômico**
- Rodar `python exemplos/03_enem_perfil_socio.py`
- Mostrar o gráfico gerado: correlação renda × nota
- Insight social: usar o gráfico para discutir desigualdade educacional

**Minuto 8-10: Demo 4 - Fault Tolerance (clímax)**
- Rodar `python exemplos/04_enem_fault_tolerance.py`
- A morte do worker é visualmente clara nos logs
- O sistema se recupera e termina o job
- Explicar: "isso é o conceito de lineage do Spark real"

## Diretrizes Técnicas Importantes

1. **Reprodutibilidade**: todos os exemplos devem rodar igual em qualquer 
   máquina. Seeds fixas onde houver aleatoriedade (exceto fault tolerance).

2. **Robustez para demo ao vivo**: capturar exceções no nível do driver, 
   nunca deixar a engine travar. Se um worker morrer fora do contexto de 
   fault tolerance, mostrar mensagem clara e seguir.

3. **Velocidade na demo**: a amostra de 100k linhas deve processar em 5-15 
   segundos com 4 workers, tempo suficiente para a plateia ver o paralelismo 
   acontecendo mas não tão longo que fique chato.

4. **Logs com timestamps em milissegundos**: para a plateia VER que os 
   workers estão de fato rodando ao mesmo tempo.

5. **Cada exemplo é autoexplicativo**: comentários no início de cada arquivo 
   exemplos/*.py explicando o que vai acontecer e quais conceitos do Spark 
   estão sendo demonstrados.

6. **README com seção "Como rodar a demo"**: passo a passo de como executar 
   os 4 exemplos em sequência, incluindo o tempo esperado de cada um.

7. **Tratamento gracioso do Ctrl+C**: se a apresentação precisar abortar, 
   todos os workers devem ser encerrados limpos.

## Primeiro Passo

Comece criando:
1. A estrutura de pastas completa
2. requirements.txt com versões fixas
3. .gitignore adequado
4. README.md com seções: Sobre, Estrutura, Como rodar, Conceitos demonstrados
5. minispark/rdd.py com a classe RDD funcionando apenas com parallelize, 
   map, filter e collect (SEM paralelismo ainda — só a lineage e a 
   execução sequencial, para validar a ideia de lazy evaluation)
6. exemplos/01_wordcount.py rodando com essa versão básica

Depois pare e me mostre o resultado para eu validar antes de adicionarmos 
multiprocessing, DAGScheduler e os exemplos do ENEM.