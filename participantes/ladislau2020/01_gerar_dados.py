# Databricks notebook source
# MAGIC %md
# MAGIC # Café Lusófono · Notebook 01 · Gerar os dados sintéticos

# COMMAND ----------

# MAGIC %md
# MAGIC ### A semente fixa (2027) garante que toda a gente obtém os mesmos dados.

# COMMAND ----------

# ============================================================
# Café Lusófono · Notebook 01 · Gerar os dados sintéticos
# Corre numa célula Python. Não precisa de internet.
# A semente fixa (2027) garante que toda a gente obtém os mesmos dados.
# ============================================================
import csv, json, os, random
from datetime import datetime, timedelta

BASE = "/Volumes/lusofono/cafe_raw/landing"   # volume criado na Missão 0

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
gerar_lote(3, 2000, "2027-01-01", 10, com_gorjeta=True)   # ← descomenta na Missão 2, passo 4
gerar_lote(4, 3000, "2027-09-10", 10, com_gorjeta=True)