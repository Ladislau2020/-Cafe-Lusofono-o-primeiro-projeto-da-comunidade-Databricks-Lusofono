# ☕ Café Lusófono: o primeiro projeto da comunidade Databricks Lusófono

> Um Lakehouse completo, do ficheiro em bruto ao dashboard, feito em conjunto pela comunidade e 100% na **Databricks Free Edition**.
> Termina o projeto até **quinta-feira, 21 de janeiro de 2027** e junta-te a nós no **primeiro encontro oficial da comunidade, sábado, 23 de janeiro de 2027**.

| | |
|---|---|
| **Nível** | Iniciante a intermédio (há missões extra para quem quiser ir mais longe) |
| **Tempo** | Trilho Essencial: 6 a 8 horas · Trilho Completo: 10 a 12 horas |
| **Custo** | Zero. Só precisas de uma conta [Databricks Free Edition](https://login.databricks.com/?dbx_source=docs&intent=CE_SIGN_UP) |
| **Dados** | 100% sintéticos, gerados por um script deste repositório. Sem internet, sem dados reais |
| **Linguagens** | SQL e um pouco de Python (o código está todo aqui, pronto a copiar) |
| **Dúvidas** | Separador **Discussions** deste repositório |

---

## Índice

1. [A história](#1-a-história)
2. [O que vais construir](#2-o-que-vais-construir)
3. [Como participar](#3-como-participar)
4. [Calendário](#4-calendário)
5. [As missões](#5-as-missões)
   - [Missão 0 · Preparar o workspace](#missão-0--preparar-o-workspace)
   - [Missão 1 · Gerar os dados](#missão-1--gerar-os-dados)
   - [Missão 2 · Bronze: ingestão com Auto Loader](#missão-2--bronze-ingestão-com-auto-loader)
   - [Missão 3 · Silver: limpar e enriquecer](#missão-3--silver-limpar-e-enriquecer)
   - [Missão 4 · Gold: tabelas para o negócio](#missão-4--gold-tabelas-para-o-negócio)
   - [Missão 5 · Dashboard e Genie](#missão-5--dashboard-e-genie)
   - [Missão 6 · Orquestrar com Lakeflow Jobs](#missão-6--orquestrar-com-lakeflow-jobs)
   - [Missão 7 · Refazer com Lakeflow Spark Declarative Pipelines](#missão-7--refazer-com-lakeflow-spark-declarative-pipelines)
   - [Missões bónus](#missões-bónus)
6. [Valores de referência](#6-valores-de-referência)
7. [Como entregar](#7-como-entregar)
8. [Como colaborar no projeto](#8-como-colaborar-no-projeto)
9. [Regras e boas práticas](#9-regras-e-boas-práticas)
10. [Documentação oficial](#10-documentação-oficial)

---

## 1. A história

O **Café Lusófono** é uma cadeia (fictícia) de cafés com 11 lojas em todos os países de língua portuguesa: Lisboa, Porto, São Paulo, Rio de Janeiro, Luanda, Maputo, Praia, Bissau, São Tomé, Díli e Malabo.

Cada loja envia os pedidos do dia em ficheiros JSON, na moeda local (EUR, BRL, AOA, MZN, CVE, XOF, STN, USD e XAF). Os ficheiros chegam com problemas reais: pedidos duplicados, lojas em falta, totais negativos, datas em três formatos diferentes e, a meio do projeto, uma coluna nova que ninguém avisou que vinha.

A direção quer responder a três perguntas, em euros:

1. Quanto vendemos por país e por dia?
2. Quais são os produtos mais vendidos em cada país?
3. Em que canal (balcão, app ou entrega) e a que horas vendemos mais?

A tua missão é construir o Lakehouse que responde a isto.

## 2. O que vais construir

```text
  Volume (ficheiros)          BRONZE                 SILVER                     GOLD                    CONSUMO
 ┌──────────────────┐   ┌──────────────────┐   ┌──────────────────────┐   ┌───────────────────────┐   ┌──────────────┐
 │ pedidos/*.json   │──▶│ pedidos          │──▶│ pedidos              │──▶│ vendas_diarias_pais   │──▶│ Dashboard    │
 │ dimensoes/*.csv  │   │ (Auto Loader)    │   │ pedidos_itens        │   │ top_produtos_pais     │   │ AI/BI        │
 └──────────────────┘   │ lojas, produtos, │   │ pedidos_rejeitados   │   │ vendas_canal_hora     │   │ Genie        │
                        │ taxas_cambio     │   └──────────────────────┘   └───────────────────────┘   └──────────────┘
                        └──────────────────┘
                          Tudo governado pelo Unity Catalog (catálogo workspace) · Orquestrado com Lakeflow Jobs
```

| Camada | Esquema no Unity Catalog | O que aprendes |
|---|---|---|
| Ficheiros | `workspace.cafe_raw` (volume `landing`) | Volumes do Unity Catalog |
| Bronze | `workspace.cafe_bronze` | Auto Loader, `read_files`, evolução de esquema |
| Silver | `workspace.cafe_silver` | Limpeza, deduplicação, datas, joins, `explode`, quarentena |
| Gold | `workspace.cafe_gold` | Agregações, funções de janela, modelação para BI |
| Consumo | Dashboard + Genie | AI/BI Dashboards, perguntas em linguagem natural |

### Os dois trilhos

| Trilho | Missões | Para quem |
|---|---|---|
| 🟢 **Essencial** | 0 a 5 | Toda a gente. Se nunca usaste Databricks, começa aqui |
| 🔵 **Completo** | 0 a 7 | Quem já fez o Essencial ou já tem experiência com Spark |
| 🟣 **Bónus** | extra | Quem quer mais: governação, Git, CI/CD, qualidade de dados |

Terminar o Trilho Essencial já é uma vitória. Não é uma competição.

## 3. Como participar

1. Dá uma ⭐ a este repositório e carrega em **Watch** para receberes novidades.
2. Apresenta-te na discussão de lançamento, no separador **Discussions**: nome, país e o trilho que vais fazer.
3. Cria a tua conta gratuita na [Databricks Free Edition](https://login.databricks.com/?dbx_source=docs&intent=CE_SIGN_UP).
4. Segue as missões ao teu ritmo. Se ficares preso, pergunta em **Discussions** (categoria Q&A). Ninguém fica para trás.
5. Entrega o teu projeto até 21 de janeiro (ver [Como entregar](#7-como-entregar)).
6. Inscreve-te no encontro de 23 de janeiro no Databricks User Groups e traz o teu projeto.

## 4. Calendário

| Quando | O quê |
|---|---|
| Semana de 21 dez | Lançamento. Missões 0 e 1 |
| 28 dez a 3 jan | Missão 2 (Bronze) |
| 4 a 10 jan | Missão 3 (Silver) |
| 11 a 17 jan | Missões 4 e 5 (Gold, Dashboard e Genie). Trilho Completo: Missões 6 e 7 |
| **Até quinta, 21 jan** | **Entrega** (pull request ou partilha em Discussions) |
| **Sábado, 23 jan 2027** | **Primeiro encontro oficial da Databricks Lusófono**: revemos o projeto juntos, mostramos alguns trabalhos e apresentamos o que aí vem na comunidade. Link de inscrição em Discussions |

O calendário é uma sugestão. Se já tens experiência, faz tudo num fim de semana.

---

## 5. As missões

> **Antes de começares**
> - Todo o código usa o catálogo `workspace`, que a Free Edition cria automaticamente.
> - As células SQL correm no **SQL Editor** ou num notebook com `%sql`. As células Python correm num notebook com computação **Serverless**.
> - Se algo falhar, lê a mensagem de erro com calma e usa o **Genie Code** (o assistente de IA do notebook) para a explicar. Depois pergunta em Discussions.

### Missão 0 · Preparar o workspace

🟢 Essencial · ⏱️ 15 min

1. Entra na Free Edition e abre o **SQL Editor**.
2. Cria os esquemas e o volume:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.cafe_raw    COMMENT 'Café Lusófono: ficheiros em bruto';
CREATE SCHEMA IF NOT EXISTS workspace.cafe_bronze COMMENT 'Café Lusófono: dados tal como chegaram';
CREATE SCHEMA IF NOT EXISTS workspace.cafe_silver COMMENT 'Café Lusófono: dados limpos e enriquecidos';
CREATE SCHEMA IF NOT EXISTS workspace.cafe_gold   COMMENT 'Café Lusófono: tabelas prontas para o negócio';
CREATE VOLUME IF NOT EXISTS workspace.cafe_raw.landing COMMENT 'Zona de chegada dos ficheiros das lojas';
```

3. Abre o **Catalog Explorer** e confirma que vês os 4 esquemas e o volume `landing`.

✅ **Feito quando:** os esquemas e o volume aparecem no Catalog Explorer.

### Missão 1 · Gerar os dados

🟢 Essencial · ⏱️ 15 min

1. Cria uma pasta `cafe_lusofono` no teu workspace e, dentro dela, um notebook Python chamado `01_gerar_dados`.
2. Copia o código abaixo para uma célula e corre. Não precisa de internet: o script gera tudo e grava no volume.

<details>
<summary><b>📄 Código do notebook 01_gerar_dados (clica para abrir)</b></summary>

```python
# ============================================================
# Café Lusófono · Notebook 01 · Gerar os dados sintéticos
# Corre numa célula Python. Não precisa de internet.
# A semente fixa (2027) garante que toda a gente obtém os mesmos dados.
# ============================================================
import csv, json, os, random
from datetime import datetime, timedelta

BASE = "/Volumes/workspace/cafe_raw/landing"   # volume criado na Missão 0

LOJAS = [  # loja_id, nome, cidade, país, moeda, data de abertura
    ("PT-LIS", "Café Lusófono Chiado",      "Lisboa",      "Portugal",              "EUR", "2024-03-01"),
    ("PT-OPO", "Café Lusófono Ribeira",     "Porto",       "Portugal",              "EUR", "2024-06-15"),
    ("BR-SAO", "Café Lusófono Paulista",    "São Paulo",   "Brasil",                "BRL", "2024-09-01"),
    ("BR-RIO", "Café Lusófono Lapa",        "Rio de Janeiro", "Brasil",             "BRL", "2025-01-10"),
    ("AO-LAD", "Café Lusófono Marginal",    "Luanda",      "Angola",                "AOA", "2025-02-01"),
    ("MZ-MPM", "Café Lusófono Polana",      "Maputo",      "Moçambique",            "MZN", "2025-04-01"),
    ("CV-RAI", "Café Lusófono Plateau",     "Praia",       "Cabo Verde",            "CVE", "2025-05-20"),
    ("GW-OXB", "Café Lusófono Bissau Velho","Bissau",      "Guiné-Bissau",          "XOF", "2025-07-01"),
    ("ST-TMS", "Café Lusófono Baía",        "São Tomé",    "São Tomé e Príncipe",   "STN", "2025-08-01"),
    ("TL-DIL", "Café Lusófono Farol",       "Díli",        "Timor-Leste",           "USD", "2025-10-01"),
    ("GQ-SSG", "Café Lusófono Malabo",      "Malabo",      "Guiné Equatorial",      "XAF", "2025-11-01"),
]
# Taxas FIXAS e APROXIMADAS, só para o exercício (1 unidade da moeda = X euros).
TAXAS = {"EUR": 1.0, "BRL": 0.16, "AOA": 0.00095, "MZN": 0.0134, "CVE": 0.00907,
         "XOF": 0.001524, "XAF": 0.001524, "STN": 0.0408, "USD": 0.86}
PRODUTOS = [  # produto_id, nome, categoria, preço base em euros
    ("P01", "Bica / Espresso",          "Café",        0.90),
    ("P02", "Galão",                    "Café",        1.60),
    ("P03", "Cappuccino",               "Café",        2.40),
    ("P04", "Café de Cabo Verde (Fogo)","Café",        2.80),
    ("P05", "Pastel de nata",           "Pastelaria",  1.30),
    ("P06", "Pão de queijo",            "Pastelaria",  1.50),
    ("P07", "Bolo de mandioca",         "Pastelaria",  2.20),
    ("P08", "Sumo de múcua",            "Bebidas",     2.50),
    ("P09", "Água de coco",             "Bebidas",     2.00),
    ("P10", "Tosta mista",              "Refeições",   3.90),
    ("P11", "Prego no pão",             "Refeições",   5.50),
    ("P12", "Chamuças (3 un.)",         "Refeições",   3.20),
]
CANAIS = ["balcao", "app", "entrega"]

def escrever_dimensoes():
    os.makedirs(f"{BASE}/dimensoes", exist_ok=True)
    with open(f"{BASE}/dimensoes/lojas.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["loja_id", "nome", "cidade", "pais", "moeda", "data_abertura"]); w.writerows(LOJAS)
    with open(f"{BASE}/dimensoes/produtos.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["produto_id", "nome", "categoria", "preco_eur"]); w.writerows(PRODUTOS)
    with open(f"{BASE}/dimensoes/taxas_cambio.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["moeda", "taxa_para_eur"]); w.writerows(TAXAS.items())

def formato_data(ts, rnd):
    # Três formatos diferentes de propósito: a Silver tem de os normalizar.
    r = rnd.random()
    if r < 0.70: return ts.strftime("%Y-%m-%d %H:%M:%S")
    if r < 0.90: return ts.strftime("%Y-%m-%dT%H:%M:%S")
    return ts.strftime("%d/%m/%Y %H:%M")

def gerar_lote(lote, n_pedidos, dia_inicio, dias, com_gorjeta=False):
    """Escreve /pedidos/lote_XX.json (um pedido JSON por linha) com problemas de qualidade de propósito."""
    rnd = random.Random(2027 + lote)
    os.makedirs(f"{BASE}/pedidos", exist_ok=True)
    linhas = []
    for i in range(n_pedidos):
        loja = rnd.choice(LOJAS)
        ts = datetime.fromisoformat(dia_inicio) + timedelta(days=rnd.randrange(dias), hours=rnd.randint(7, 21), minutes=rnd.randrange(60), seconds=rnd.randrange(60))
        itens = [{"produto_id": p[0], "qtd": rnd.randint(1, 3)} for p in rnd.sample(PRODUTOS, rnd.randint(1, 4))]
        total_eur = sum(next(x[3] for x in PRODUTOS if x[0] == it["produto_id"]) * it["qtd"] for it in itens)
        pedido = {
            "pedido_id": f"L{lote:02d}-{i:05d}",
            "loja_id": loja[0],
            "data_hora": formato_data(ts, rnd),
            "canal": rnd.choice(CANAIS),
            "itens": itens,
            "total_local": round(total_eur / TAXAS[loja[4]], 2),
            "moeda": loja[4],
        }
        if com_gorjeta:                       # coluna nova no lote 3: evolução de esquema
            pedido["gorjeta_local"] = round(pedido["total_local"] * rnd.choice([0, 0, 0.05, 0.10]), 2)
        r = rnd.random()                      # problemas de qualidade
        if r < 0.01:   pedido["loja_id"] = None
        elif r < 0.02: pedido["total_local"] = -pedido["total_local"]
        elif r < 0.025: pedido["pedido_id"] = None
        linhas.append(pedido)
        if rnd.random() < 0.03:               # ~3% de pedidos duplicados (reenvio da app)
            linhas.append(dict(pedido))
    with open(f"{BASE}/pedidos/lote_{lote:02d}.json", "w", encoding="utf-8") as f:
        for p in linhas:
            f.write(json.dumps(p, ensure_ascii=False) + "\n")
    print(f"lote_{lote:02d}.json: {len(linhas)} linhas")

# --- Lotes 1 e 2: corre já. O lote 3 fica para a Missão 2 (evolução de esquema). ---
escrever_dimensoes()
gerar_lote(1, 4000, "2026-12-01", 15)
gerar_lote(2, 4000, "2026-12-16", 16)
# gerar_lote(3, 2000, "2027-01-01", 10, com_gorjeta=True)   # ← descomenta na Missão 2, passo 4
```

</details>

3. Vai ao Catalog Explorer, abre o volume `landing` e espreita os ficheiros. Abre um `lote_01.json` e tenta encontrar, a olho, um pedido com problemas.

✅ **Feito quando:** o notebook mostra `lote_01.json: 4120 linhas` e `lote_02.json: 4128 linhas`.

> 💡 **Porquê uma semente fixa?** Com `random.Random(2027 + lote)` toda a comunidade gera exatamente os mesmos dados. Assim podemos comparar resultados (ver [Valores de referência](#6-valores-de-referência)).

### Missão 2 · Bronze: ingestão com Auto Loader

🟢 Essencial · ⏱️ 1 a 2 h

**Objetivo:** carregar os ficheiros para tabelas Delta sem os alterar, guardando de onde veio cada linha.

**Passo 1. Dimensões com `read_files` (SQL Editor)**

```sql
CREATE OR REPLACE TABLE workspace.cafe_bronze.lojas AS
SELECT * FROM read_files('/Volumes/workspace/cafe_raw/landing/dimensoes/lojas.csv', format => 'csv', header => true);

CREATE OR REPLACE TABLE workspace.cafe_bronze.produtos AS
SELECT * FROM read_files('/Volumes/workspace/cafe_raw/landing/dimensoes/produtos.csv', format => 'csv', header => true);

CREATE OR REPLACE TABLE workspace.cafe_bronze.taxas_cambio AS
SELECT * FROM read_files('/Volumes/workspace/cafe_raw/landing/dimensoes/taxas_cambio.csv', format => 'csv', header => true);
```

**Passo 2. Pedidos com Auto Loader (notebook Python `02_bronze`)**

```python
from pyspark.sql import functions as F

BASE = "/Volumes/workspace/cafe_raw/landing"
CHECKPOINT = f"{BASE}/_checkpoints/bronze_pedidos"

consulta = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", CHECKPOINT)          # onde o Auto Loader guarda o esquema inferido
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaHints", "data_hora STRING, total_local DOUBLE")
    .load(f"{BASE}/pedidos/")
    .withColumn("_ficheiro", F.col("_metadata.file_path"))     # linhagem: de que ficheiro veio a linha
    .withColumn("_ingestao_ts", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", CHECKPOINT)                  # lembra-se dos ficheiros já lidos
    .option("mergeSchema", "true")
    .trigger(availableNow=True)                                # lê o que há de novo e para (o modo suportado em Serverless)
    .toTable("workspace.cafe_bronze.pedidos")
)
consulta.awaitTermination()
print(spark.table("workspace.cafe_bronze.pedidos").count(), "linhas na Bronze")
```

**Passo 3. Prova que é incremental.** Corre a mesma célula outra vez. O número de linhas não muda: o Auto Loader sabe que já leu estes ficheiros.

**Passo 4. Evolução de esquema.** No notebook `01_gerar_dados`, descomenta a última linha (lote 3) e corre só essa linha. O lote 3 traz uma coluna nova, `gorjeta_local`. Volta ao `02_bronze` e corre:

- Na **primeira** execução o stream **para com um erro** (`UnknownFieldException`). **É de propósito:** o Auto Loader encontrou uma coluna nova, atualizou o esquema e parou para não perderes dados em silêncio.
- Corre **outra vez**. Agora a coluna `gorjeta_local` entra na tabela e os pedidos antigos ficam com `NULL` nessa coluna.

**Passo 5. Explora.**

```sql
SELECT _ficheiro, count(*) AS linhas FROM workspace.cafe_bronze.pedidos GROUP BY ALL ORDER BY 1;
DESCRIBE HISTORY workspace.cafe_bronze.pedidos;   -- uma versão por cada escrita
SELECT * FROM workspace.cafe_bronze.pedidos WHERE _rescued_data IS NOT NULL;  -- dados que não encaixaram no esquema
```

✅ **Feito quando:** `workspace.cafe_bronze.pedidos` tem **10 303 linhas** e a coluna `gorjeta_local`.

> 🎓 **Para a certificação Data Engineer Associate:** Auto Loader, `schemaLocation`, `checkpointLocation`, `availableNow` e modos de evolução de esquema saem no exame (secção Data Ingestion and Loading).

### Missão 3 · Silver: limpar e enriquecer

🟢 Essencial · ⏱️ 1 a 2 h

**Regras de negócio da Silver**

| Problema na Bronze | Regra |
|---|---|
| Datas em 3 formatos (`2026-12-01 10:00:00`, `2026-12-01T10:00:00`, `01/12/2026 10:00`) | Converter tudo para `TIMESTAMP` |
| `pedido_id` em falta, `loja_id` em falta, total ≤ 0 ou data impossível de ler | Não entra na Silver: vai para `pedidos_rejeitados`, com o motivo |
| Pedidos duplicados | Ficar com um só por `pedido_id` |
| Valores em moeda local | Converter para euros com `taxas_cambio` |
| Lista de produtos dentro do pedido (`itens`) | Criar uma tabela com uma linha por produto vendido |

**Passo 1. Uma vista com as datas já convertidas (SQL Editor)**

```sql
CREATE OR REPLACE VIEW workspace.cafe_silver.v_pedidos_base AS
SELECT *,
  coalesce(
    try_to_timestamp(data_hora, 'yyyy-MM-dd HH:mm:ss'),
    try_to_timestamp(data_hora, "yyyy-MM-dd'T'HH:mm:ss"),
    try_to_timestamp(data_hora, 'dd/MM/yyyy HH:mm')
  ) AS data_hora_ts
FROM workspace.cafe_bronze.pedidos;
```

**Passo 2. Pedidos válidos, sem duplicados e em euros**

```sql
CREATE OR REPLACE TABLE workspace.cafe_silver.pedidos
COMMENT 'Pedidos válidos, sem duplicados, com valores em euros' AS
WITH validos AS (
  SELECT * FROM workspace.cafe_silver.v_pedidos_base
  WHERE pedido_id IS NOT NULL AND loja_id IS NOT NULL AND total_local > 0 AND data_hora_ts IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY pedido_id ORDER BY _ingestao_ts) = 1
)
SELECT
  v.pedido_id, v.loja_id, l.nome AS loja, l.cidade, l.pais,
  v.data_hora_ts AS data_hora, CAST(v.data_hora_ts AS DATE) AS data,
  v.canal, v.moeda, v.total_local,
  CAST(round(v.total_local * t.taxa_para_eur, 2) AS DECIMAL(12,2))                    AS total_eur,
  CAST(round(coalesce(v.gorjeta_local, 0) * t.taxa_para_eur, 2) AS DECIMAL(12,2))    AS gorjeta_eur,
  v.itens
FROM validos v
JOIN workspace.cafe_bronze.lojas        l ON v.loja_id = l.loja_id
JOIN workspace.cafe_bronze.taxas_cambio t ON v.moeda   = t.moeda;
```

**Passo 3. Quarentena: os pedidos rejeitados e o porquê**

```sql
CREATE OR REPLACE TABLE workspace.cafe_silver.pedidos_rejeitados AS
SELECT *,
  CASE WHEN pedido_id IS NULL    THEN 'pedido_id em falta'
       WHEN loja_id IS NULL      THEN 'loja_id em falta'
       WHEN total_local <= 0     THEN 'total inválido'
       ELSE 'data inválida' END AS motivo
FROM workspace.cafe_silver.v_pedidos_base
WHERE pedido_id IS NULL OR loja_id IS NULL OR total_local <= 0 OR data_hora_ts IS NULL;
```

**Passo 4. Uma linha por produto vendido (`explode`)**

```sql
CREATE OR REPLACE TABLE workspace.cafe_silver.pedidos_itens AS
SELECT x.pedido_id, x.pais, x.data, x.canal,
       pr.produto_id, pr.nome AS produto, pr.categoria, x.item.qtd AS qtd,
       CAST(x.item.qtd * pr.preco_eur AS DECIMAL(12,2)) AS valor_eur
FROM (SELECT p.*, explode(p.itens) AS item FROM workspace.cafe_silver.pedidos p) x
JOIN workspace.cafe_bronze.produtos pr ON x.item.produto_id = pr.produto_id;
```

<details>
<summary><b>🐍 Preferes PySpark? A mesma Silver em Python (clica para abrir)</b></summary>

```python
from pyspark.sql import functions as F, Window

b = spark.table("workspace.cafe_bronze.pedidos")
lojas = spark.table("workspace.cafe_bronze.lojas").select("loja_id", F.col("nome").alias("loja"), "cidade", "pais")
taxas = spark.table("workspace.cafe_bronze.taxas_cambio")

b = b.withColumn("data_hora_ts", F.coalesce(
        F.try_to_timestamp("data_hora", F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp("data_hora", F.lit("yyyy-MM-dd'T'HH:mm:ss")),
        F.try_to_timestamp("data_hora", F.lit("dd/MM/yyyy HH:mm"))))

valido = (F.col("pedido_id").isNotNull() & F.col("loja_id").isNotNull()
          & (F.col("total_local") > 0) & F.col("data_hora_ts").isNotNull())

w = Window.partitionBy("pedido_id").orderBy("_ingestao_ts")
silver = (b.filter(valido)
           .withColumn("n", F.row_number().over(w)).filter("n = 1").drop("n")
           .join(lojas, "loja_id").join(taxas, "moeda")
           .withColumn("total_eur", F.round(F.col("total_local") * F.col("taxa_para_eur"), 2).cast("decimal(12,2)"))
           .withColumn("gorjeta_eur", F.round(F.coalesce("gorjeta_local", F.lit(0)) * F.col("taxa_para_eur"), 2).cast("decimal(12,2)"))
           .withColumn("data", F.to_date("data_hora_ts"))
           .select("pedido_id", "loja_id", "loja", "cidade", "pais", F.col("data_hora_ts").alias("data_hora"), "data",
                   "canal", "moeda", "total_local", "total_eur", "gorjeta_eur", "itens"))
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.cafe_silver.pedidos")
```

Os rejeitados e os itens ficam como desafio: usa `~valido` (com cuidado com os `NULL`!) e `F.explode("itens")`.

</details>

**Passo 5. Confirma**

```sql
SELECT 'silver' AS tabela, count(*) AS linhas FROM workspace.cafe_silver.pedidos
UNION ALL SELECT 'rejeitados', count(*) FROM workspace.cafe_silver.pedidos_rejeitados
UNION ALL SELECT 'itens', count(*) FROM workspace.cafe_silver.pedidos_itens;

SELECT motivo, count(*) FROM workspace.cafe_silver.pedidos_rejeitados GROUP BY ALL;
```

✅ **Feito quando:** os números batem certo com os [Valores de referência](#6-valores-de-referência).

> 🤔 **Pensa nisto:** 10 303 linhas na Bronze, mas a Silver e os rejeitados juntos não chegam a esse número. Para onde foram as outras linhas?

### Missão 4 · Gold: tabelas para o negócio

🟢 Essencial · ⏱️ 45 min

Uma tabela Gold por pergunta da direção:

```sql
-- 1. Quanto vendemos por país e por dia?
CREATE OR REPLACE TABLE workspace.cafe_gold.vendas_diarias_pais AS
SELECT data, pais,
       count(*)                     AS pedidos,
       sum(total_eur)               AS receita_eur,
       round(avg(total_eur), 2)     AS ticket_medio_eur,
       sum(gorjeta_eur)             AS gorjetas_eur
FROM workspace.cafe_silver.pedidos
GROUP BY data, pais;

-- 2. Quais são os produtos mais vendidos em cada país?
CREATE OR REPLACE TABLE workspace.cafe_gold.top_produtos_pais AS
SELECT pais, produto, categoria,
       sum(qtd)       AS unidades,
       sum(valor_eur) AS receita_eur,
       rank() OVER (PARTITION BY pais ORDER BY sum(qtd) DESC) AS posicao
FROM workspace.cafe_silver.pedidos_itens
GROUP BY pais, produto, categoria;

-- 3. Em que canal e a que horas vendemos mais?
CREATE OR REPLACE TABLE workspace.cafe_gold.vendas_canal_hora AS
SELECT canal, hour(data_hora) AS hora,
       count(*)       AS pedidos,
       sum(total_eur) AS receita_eur
FROM workspace.cafe_silver.pedidos
GROUP BY canal, hour(data_hora);
```

Agora responde às perguntas com SQL e guarda as respostas para a entrega:

```sql
SELECT pais, sum(receita_eur) AS receita FROM workspace.cafe_gold.vendas_diarias_pais GROUP BY pais ORDER BY receita DESC;
SELECT * FROM workspace.cafe_gold.top_produtos_pais WHERE posicao = 1 ORDER BY pais;
SELECT * FROM workspace.cafe_gold.vendas_canal_hora ORDER BY receita_eur DESC LIMIT 5;
```

✅ **Feito quando:** tens as três tabelas Gold e sabes responder às três perguntas.

### Missão 5 · Dashboard e Genie

🟢 Essencial · ⏱️ 1 h

**Dashboard AI/BI**

1. Menu **Dashboards → Create dashboard**. Nome: `Café Lusófono`.
2. No separador **Data**, junta as três tabelas Gold.
3. Cria pelo menos 4 visualizações:
   - um contador com a receita total em euros;
   - uma linha com a receita diária por país;
   - barras com o produto n.º 1 de cada país;
   - um mapa de calor (heatmap) com canal × hora.
4. Acrescenta um filtro por país. Publica o dashboard.

**Genie**

1. Menu **Genie → New**. Escolhe as tabelas `cafe_gold.*` e `cafe_silver.pedidos`.
2. Nas instruções do espaço Genie escreve, por exemplo: *"Os valores estão em euros. Responde em português. 'Receita' é a soma de total_eur."*
3. Faz pelo menos 3 perguntas em português, por exemplo:
   - *Qual foi o país com mais receita na segunda quinzena de dezembro?*
   - *Qual é o ticket médio por canal?*
   - *A que hora vende mais a loja de Luanda?*
4. Confirma uma das respostas com uma consulta SQL tua. A IA acertou?

✅ **Feito quando:** tens um dashboard publicado e um espaço Genie com 3 perguntas respondidas. Tira capturas de ecrã para a entrega.

🎉 **Parabéns, terminaste o Trilho Essencial!**

### Missão 6 · Orquestrar com Lakeflow Jobs

🔵 Completo · ⏱️ 1 h

1. Coloca a Silver e a Gold em notebooks: `03_silver` e `04_gold` (o código SQL das Missões 3 e 4, numa célula `%sql` cada um, ou em ficheiros `.sql`).
2. Menu **Jobs & Pipelines → Create → Job**. Nome: `cafe_lusofono_diario`.
3. Cria 3 tarefas em sequência, todas com computação Serverless:
   `bronze` (notebook `02_bronze`) → `silver` (`03_silver`) → `gold` (`04_gold`).
4. Gera um lote novo no notebook `01_gerar_dados` (depois de registares os valores de referência):
   ```python
   gerar_lote(4, 1500, "2027-01-11", 5, com_gorjeta=True)
   ```
5. Corre o job (**Run now**) e confirma que o lote 4 chegou ao dashboard.
6. Acrescenta um agendamento diário (**Schedule**) e deixa-o **em pausa** para não gastares a quota diária da Free Edition.

**Desafio extra:** acrescenta uma tarefa **If/else condition** que só corre a Gold se a Silver tiver linhas novas, ou uma notificação por email quando o job falha.

✅ **Feito quando:** o job corre de ponta a ponta sem erros e vês o histórico da execução.

### Missão 7 · Refazer com Lakeflow Spark Declarative Pipelines

🔵 Completo · ⏱️ 2 h

O mesmo fluxo, mas **declarativo**: dizes *o que* queres e o Lakeflow trata do *como* (ordem, incrementalidade, checkpoints e qualidade de dados).

1. Cria o esquema `workspace.cafe_pipeline`.
2. **Jobs & Pipelines → Create → ETL pipeline**. Catálogo `workspace`, esquema `cafe_pipeline`, Serverless.
3. Num ficheiro SQL `transformations/cafe.sql`:

```sql
-- Bronze: streaming table com Auto Loader
CREATE OR REFRESH STREAMING TABLE pedidos_bronze AS
SELECT *, _metadata.file_path AS _ficheiro
FROM STREAM read_files('/Volumes/workspace/cafe_raw/landing/pedidos/',
                       format => 'json', schemaHints => 'data_hora STRING, total_local DOUBLE');

CREATE OR REFRESH MATERIALIZED VIEW lojas AS
SELECT * FROM read_files('/Volumes/workspace/cafe_raw/landing/dimensoes/lojas.csv', format => 'csv', header => true);

CREATE OR REFRESH MATERIALIZED VIEW taxas_cambio AS
SELECT * FROM read_files('/Volumes/workspace/cafe_raw/landing/dimensoes/taxas_cambio.csv', format => 'csv', header => true);

-- Silver: expectativas de qualidade de dados
CREATE OR REFRESH STREAMING TABLE pedidos_silver (
  CONSTRAINT pedido_com_id   EXPECT (pedido_id IS NOT NULL)   ON VIOLATION DROP ROW,
  CONSTRAINT pedido_com_loja EXPECT (loja_id IS NOT NULL)     ON VIOLATION DROP ROW,
  CONSTRAINT total_positivo  EXPECT (total_local > 0)         ON VIOLATION DROP ROW,
  CONSTRAINT data_legivel    EXPECT (data_hora_ts IS NOT NULL)
) AS
SELECT pedido_id, loja_id, canal, moeda, total_local, itens,
       coalesce(try_to_timestamp(data_hora, 'yyyy-MM-dd HH:mm:ss'),
                try_to_timestamp(data_hora, "yyyy-MM-dd'T'HH:mm:ss"),
                try_to_timestamp(data_hora, 'dd/MM/yyyy HH:mm')) AS data_hora_ts
FROM STREAM(pedidos_bronze);

-- Gold: materialized view
CREATE OR REFRESH MATERIALIZED VIEW receita_diaria_pais AS
SELECT CAST(s.data_hora_ts AS DATE) AS data, l.pais,
       count(DISTINCT s.pedido_id) AS pedidos,
       sum(round(s.total_local * t.taxa_para_eur, 2)) AS receita_eur
FROM pedidos_silver s
JOIN lojas l        ON s.loja_id = l.loja_id
JOIN taxas_cambio t ON s.moeda   = t.moeda
GROUP BY ALL;
```

4. Corre o pipeline. Abre cada tabela e vê o separador **Data quality**: quantas linhas passaram e quantas foram descartadas por cada regra?
5. Compara `receita_diaria_pais` com a tua `cafe_gold.vendas_diarias_pais`. **A receita total é diferente. Porquê?** Corrige o pipeline para dar o mesmo resultado que a Missão 4. (Pista: o que é que a Missão 3 fazia e esta Silver não faz?)

> ⚠️ A Free Edition permite **um pipeline ativo de cada tipo**. Se criares mais pipelines, apaga ou pára os que não usas.

✅ **Feito quando:** o pipeline corre, vês as métricas de qualidade e a receita bate certo com a da Missão 4.

### Missões bónus

🟣 Para quem quer mais. Escolhe as que quiseres.

| Bónus | Desafio | Tema da certificação DEA |
|---|---|---|
| B1 · Governação | Acrescenta comentários a todas as colunas Gold (`COMMENT ON COLUMN`), etiquetas (`SET TAGS`) e uma vista que esconde a loja de Malabo a quem não pertencer a um grupo | Governance and Security |
| B2 · Git | Liga o workspace ao teu GitHub com **Git folders** e faz commit dos notebooks | Implementing CI/CD |
| B3 · Bundles | Empacota o job da Missão 6 com **Declarative Automation Bundles** (`databricks bundle init`, `validate`, `deploy`) | Implementing CI/CD |
| B4 · Qualidade | Cria uma tabela `qualidade_diaria` com a % de rejeitados por loja e por dia, e um alerta SQL quando passar de 5% | Monitoring |
| B5 · Otimização | Aplica *liquid clustering* (`CLUSTER BY`) a `cafe_silver.pedidos` e compara o plano de execução (`EXPLAIN`) antes e depois | Optimization |
| B6 · SCD | As taxas de câmbio mudam. Guarda o histórico com `MERGE` (SCD tipo 2) e usa a taxa válida na data do pedido | Data Transformation |

---

## 6. Valores de referência

Como toda a gente usa a mesma semente, depois dos **lotes 1, 2 e 3** os teus números devem ser estes:

| Verificação | Valor esperado |
|---|---|
| `cafe_bronze.pedidos` depois dos lotes 1 e 2 | 8 248 linhas |
| `cafe_bronze.pedidos` depois do lote 3 | 10 303 linhas |
| `cafe_silver.pedidos` | 9 754 pedidos |
| `cafe_silver.pedidos_rejeitados` | 254 linhas (62 sem `pedido_id`, 103 sem loja, 89 com total inválido) |
| `cafe_silver.pedidos_itens` | 24 464 linhas |
| Receita total em euros | cerca de 121 694 € |
| País com mais receita | Brasil (2 lojas), seguido de Portugal (2 lojas) |
| Datas cobertas | 1 dez 2026 a 10 jan 2027 (41 dias) |

Os números foram calculados com a lógica deste README. Se os teus forem diferentes, não é mau sinal: é uma ótima pergunta para abrir em **Discussions**. Descobrir porquê é metade da aprendizagem.

## 7. Como entregar

Escolhe uma das opções, até **quinta-feira, 21 de janeiro de 2027**:

**Opção A · Pull request (recomendada, conta para o teu portefólio)**

1. Faz *fork* deste repositório.
2. Cria a pasta `participantes/<o-teu-utilizador-github>/` com:
   - `README.md` com o trilho que fizeste, as respostas às 3 perguntas da direção, o que aprendeste e o que foi mais difícil;
   - os teus notebooks exportados (`File → Export → Source file` ou `.ipynb`);
   - 2 ou 3 capturas de ecrã (dashboard, Genie, job ou pipeline).
3. Abre um *pull request* com o título `Entrega: <o teu nome> · <Essencial|Completo>`.

**Opção B · Partilha rápida**

Responde à discussão **"Mostra o teu Café Lusófono"** com uma captura de ecrã do teu dashboard e 3 linhas sobre o que aprendeste.

No encontro de 23 de janeiro pedimos a alguns voluntários que mostrem o seu projeto em 5 minutos. Se quiseres ser um deles, diz-nos na tua entrega.

## 8. Como colaborar no projeto

Este é um projeto **da comunidade**. Além de fazeres as missões, podes ajudar:

| Papel | Como ajudas |
|---|---|
| 🧭 Guardião de missão | Acompanhas as dúvidas de uma missão em Discussions |
| 🔍 Revisor | Revês *pull requests* de outros participantes e deixas sugestões construtivas |
| ✍️ Documentação | Melhoras este README, crias um glossário ou explicas um conceito difícil |
| 🧪 Testes | Escreves verificações automáticas para os valores de referência |
| 🎨 Visualização | Propões um dashboard de referência melhor |
| 💡 Ideias | Propões a próxima missão ou o próximo projeto da comunidade |

Quem começa agora pode contribuir com documentação, testes e revisão: não é preciso ser especialista. Para propor uma alteração, abre uma *issue* ou um *pull request*.

## 9. Regras e boas práticas

- **Usa só os dados sintéticos deste projeto.** Nunca uses dados, credenciais ou código da tua empresa.
- **Nunca publiques tokens, palavras-passe ou URLs privados** do teu workspace no GitHub.
- A Databricks Free Edition é para uso não comercial e tem quotas diárias de computação: se esgotares a quota, continua no dia seguinte (os dados não se perdem).
- As taxas de câmbio do projeto são valores fixos e aproximados, escolhidos só para o exercício.
- Sê gentil nas revisões e nas discussões. Todos começámos algures.

## 10. Documentação oficial

- [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition) e [limitações da Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Volumes do Unity Catalog](https://docs.databricks.com/aws/en/volumes/)
- [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/) e [evolução de esquema](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
- [`read_files`](https://docs.databricks.com/aws/en/sql/language-manual/functions/read_files)
- [Arquitetura Medallion](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [AI/BI Dashboards](https://docs.databricks.com/aws/en/dashboards/) e [Genie](https://docs.databricks.com/aws/en/genie/)
- [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/)
- [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/) e [expectativas](https://docs.databricks.com/aws/en/ldp/expectations)
- [Certificação Data Engineer Associate](https://www.databricks.com/learn/certification/data-engineer-associate)

---

<p align="center"><b>Databricks Lusófono</b> · o Databricks User Group da comunidade de língua portuguesa<br>
Databricks User Groups · LinkedIn · WhatsApp · #DatabricksLusófono</p>
