
from datetime import datetime, timedelta

from airflow.decorators import dag, task
import pandas as pd

# ============================================================
# IMPORTS - EXTRACTION
# ============================================================

from cotacao_dolar.extraction.extraction import (
    extrair_cotacao as get_cotacao
)

# ============================================================
# IMPORTS - BRONZE
# ============================================================

from cotacao_dolar.bronze.bronze import (
    write_bronze as salvar_bronze
)

# ============================================================
# IMPORTS - SILVER
# ============================================================

from cotacao_dolar.silver.silver import (
    read_bronze as carregar_bronze,
    tipar_cotacao,
    remover_duplicidades,
    write_silver
)

# ============================================================
# IMPORTS - GOLD
# ============================================================

from cotacao_dolar.gold.gold import (
    read_silver as carregar_silver,
    preparar_gold,
    write_gold as salvar_gold
)


# ============================================================
# CONFIGURAÇÕES DO DAG
# ============================================================

default_args = {
    "owner": "renato",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="pipeline_etl_cotacao",
    default_args=default_args,
    description="Pipeline ETL de cotação do dólar - Bronze e Silver",
    schedule="20 08,18 * * *",
    catchup=False,
    tags=["portfolio", "etl", "bronze", "silver"]
)


def pipeline_cambio_cloud():

    # ========================================================
    # 1. EXTRACTION
    # ========================================================

    @task()
    def extrair_cotacao():

        dados = get_cotacao()

        print("[EXTRACT] Cotação extraída com sucesso")

        return dados


    # ========================================================
    # 2. BRONZE - ESCRITA
    # ========================================================

    @task()
    def escrita_bronze(dados: dict):

        arquivo = salvar_bronze(dados)

        print(f"[BRONZE] Arquivo gerado: {arquivo}")

        return str(arquivo)


    # ========================================================
    # 3. SILVER - LEITURA BRONZE
    # ========================================================

    @task()
    def leitura_bronze():

        df = carregar_bronze()

        print("[SILVER] Leitura da Bronze concluída")

        print(f"[SILVER] Total de registros: {len(df)}")

        return df.to_dict(orient="records")


    # ========================================================
    # 4. SILVER - TIPAGEM
    # ========================================================

    @task()
    def tipagem_dados(dados: list):
        import pandas as pd
        df = pd.DataFrame(dados)
        df_silver = tipar_cotacao(df)
        print("[SILVER] Tipagem concluída")
        df_silver["data_referencia"] = (
        df_silver["data_referencia"].apply(
            lambda x: x.isoformat() if pd.notna(x) else None
        )
        )

        return df_silver.to_dict(orient="records")


    # ========================================================
    # 5. SILVER - REMOÇÃO DE DUPLICIDADES
    # ========================================================

    @task()
    def deduplicacao(dados: list):

        import pandas as pd

        df = pd.DataFrame(dados)

        df_silver = remover_duplicidades(df)

        print(
            f"[SILVER] Registros após deduplicação: "
            f"{len(df_silver)}"
        )

        return df_silver.to_dict(orient="records")


    # ========================================================
    # 6. SILVER - ESCRITA
    # ========================================================

    @task()
    def escrita_silver(dados: list):

        import pandas as pd

        df_silver = pd.DataFrame(dados)

        arquivo = write_silver(df_silver)

        print(f"[SILVER] Arquivo gerado: {arquivo}")

        return str(arquivo)

    # ========================================================
    # 7. GOLD - ESCRITA
    # ========================================================


    @task()
    def leitura_silver():
        import pandas as pd
        df = carregar_silver()
        print("[GOLD] Leitura da Silver concluída")
        print(f"[GOLD] Total de registros: {len(df)}")
        # Normaliza a coluna de data
        if "data_referencia" in df.columns:
            df["data_referencia"] = pd.to_datetime(
                df["data_referencia"],
                utc=True,
                errors="coerce"
            ).apply(
                lambda x: x.isoformat() if pd.notna(x) else None
            )
        # Converte outras colunas datetime
        for coluna in df.select_dtypes(
            include=["datetime", "datetimetz"]
        ).columns:
            df[coluna] = df[coluna].apply(
                lambda x: x.isoformat() if pd.notna(x) else None
            )
        return df.to_dict(orient="records")


    @task()
    def tratamento_gold(dados):
        df = pd.DataFrame(dados)
        registros = preparar_gold(df)
        print(
        f"[GOLD] Registros após consolidação: {len(registros)}"
        )
        return registros


    @task()
    def escrita_gold(dados: list):
        import pandas as pd
        df_gold = pd.DataFrame(dados)
        total = salvar_gold(df_gold)
        print(
            f"[GOLD] Carga concluída. "
            f"Registros processados: {total}"
        )
        return total


    # ========================================================
    # WORKFLOW - ORQUESTRAÇÃO
    # ========================================================

    cotacao = extrair_cotacao()

    bronze = escrita_bronze(cotacao)

    dados_bronze = leitura_bronze()

    dados_tipados = tipagem_dados(dados_bronze)

    dados_deduplicados = deduplicacao(dados_tipados)

    silver = escrita_silver(dados_deduplicados)



    # GOLD - leitura dos arquivos Silver
    dados_silver = leitura_silver()

    #dados_silver = leitura_silver()

    dados_gold = tratamento_gold(dados_silver)

    gold = escrita_gold(dados_gold)

    #gold = escrita_gold()

    # Dependências de execução
    # Dependências de execução
    bronze >> dados_bronze
    dados_bronze >> dados_tipados
    dados_tipados >> dados_deduplicados
    dados_deduplicados >> silver
    silver >> dados_silver
    dados_silver >> dados_gold
    dados_gold >> gold


pipeline_cambio_cloud()