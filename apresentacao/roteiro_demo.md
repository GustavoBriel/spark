# Roteiro da demonstração ao vivo — minispark

**Duração total: ~10 minutos.** Cada demo é autoexplicativa nos logs;
você só precisa rodar, narrar e apontar o que aparece na tela.

## Pré-requisitos (rodar uma vez antes da apresentação)

```powershell
# 1. Dependências Python
pip install -r requirements.txt

# 2. Amostra do ENEM (sintética, ~3s para gerar)
python scripts\gerar_amostra_sintetica.py
```

> Para dados reais do INEP, rode `scripts\download_enem.py` (700 MB) e
> depois `scripts\preparar_amostra.py`. Para a demo, o sintético basta.

## Minuto 0–1 — Apresentar a engine

Mostrar a árvore do projeto:

```
spark/
├── minispark/         # a engine (8 módulos, sem pyspark/dask/ray)
├── exemplos/          # 4 demos que rodam ao vivo
├── scripts/           # baixar/preparar/gerar amostra
├── dados/             # CSVs
├── tests/             # 33 testes pytest
└── apresentacao/      # este roteiro + gráficos gerados
```

Abrir `minispark\rdd.py` e mostrar a classe RDD em ~30 segundos:
- transformações **lazy** (`map`, `filter`, `flatMap`, `reduceByKey`, …)
- ações que disparam execução (`collect`, `count`, `reduce`, …)
- `lineage()` e `toDebugString()` — a árvore que permite fault tolerance.

## Minuto 1–3 — Demo 1: WordCount

```powershell
python exemplos\01_wordcount.py
```

Pontos a apontar conforme o terminal rola:

1. **Pool pronto** — os 4 workers sobem antes de qualquer trabalho.
2. **DAG impresso ANTES da execução** — confirma a lazy evaluation.
3. Stages planejados: `Stage 0 (flatMap → map → filter → map) → Stage 1 (shuffle: reduceByKey)`.
4. Workers de cores distintas processando partições em paralelo — PIDs diferentes nos logs.
5. **Resultado final**: top 15 palavras agrupadas e contadas.

**Fala-chave:** "isso é exatamente o que o Spark faz, mas em escala
distribuída — múltiplos JVMs em vez de múltiplos processos Python."

## Minuto 3–6 — Demo 2: ENEM Notas por UF

```powershell
python exemplos\02_enem_notas_por_uf.py
```

Pontos a apontar:

1. **`readCSV`** carrega 100.000 registros em ~200 ms.
2. O DAG agora tem **3 stages** (`map → shuffle → map`) — o `reduceByKey`
   no meio força a divisão.
3. Cada worker processa 25.000 registros por partição em paralelo.
4. **Stage 1 (shuffle)** mostra os buckets: total de pares, distribuição
   por hash da chave.
5. Pipeline completo em **menos de 1 s**.
6. **Ranking final**: DF, SP, RS, SC no topo; estados do N/NE no fim — o
   padrão que aparece nos relatórios do INEP.

## Minuto 6–8 — Demo 3: Perfil socioeconômico

```powershell
python exemplos\03_enem_perfil_socio.py
```

Pontos a apontar:

1. Pipeline um pouco mais elaborado: cada participante vira
   `(faixa_renda, média_das_5_notas)`.
2. Mesmo padrão de 3 stages, mesmo paralelismo entre workers.
3. **Resultado salvo como PNG**: abrir `apresentacao\grafico_renda_x_nota.png`.
4. Barras crescentes monotônicas: faixa A (sem renda) → faixa Q (mais de
   20 SM), nota média subindo de ~460 para ~600 pontos.
5. **Insight social** — abrir espaço para discutir desigualdade educacional.

## Minuto 8–10 — Demo 4: Fault Tolerance (clímax)

```powershell
python exemplos\04_enem_fault_tolerance.py
```

Mesma análise do exemplo 2, mas com um worker programado para morrer 0,3 s
depois do `collect()` ser disparado. Os logs ficam dramáticos:

```
22:50:23.707  ☠️  [DEMO] kill_random_worker() acionado — derrubando Worker-2
22:50:23.712  💀 Worker-2 (PID=14520) não respondeu — declarado morto!
22:50:23.713  🔍 Partição 1 estava sendo processada por Worker-2
22:50:23.713  🔄 Re-submetendo partição 1 via lineage…
22:50:23.718  🆙 Subindo novo Worker-5 para manter o pool
22:50:24.347  [WORKER-1] partição 1 concluída em 272ms   ← recomputou!
22:50:30.530  ✅ Job concluído APESAR da falha — ranking idêntico ao demo 2.
```

**Fala-chave:** "isso é exatamente o conceito de **lineage** do Spark
real — guardar como cada RDD foi construído permite recomputar SÓ o que
se perdeu, sem precisar refazer o job inteiro. É o que viabiliza
processamento distribuído confiável em clusters de milhares de máquinas
onde falhas são rotina."

> **Detalhe técnico**: o exemplo 04 inclui um `map(trabalho_pesado_didatico)`
> artificial só para o stage durar tempo suficiente para o kill cair no
> meio do processamento. Em pipelines reais (parsing JSON, joins,
> agregações múltiplas) o trabalho seria pesado naturalmente.

## Plano B (se algo travar)

- Os 4 exemplos são independentes. Se um falhar, vá para o próximo.
- Se o kill do exemplo 04 não pegar uma partição em progresso (timing
  raro), rode o exemplo de novo — o resultado depende de quando o
  `terminate` chega ao SO.
- Em último caso, abrir `tests/` no editor e rodar `pytest -v`: as 33
  asserções passam em ~4 segundos, com cobertura clara da engine.
