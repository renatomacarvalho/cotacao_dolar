
import os
from pathlib import Path

import pandas as pd
import psycopg
from dotenv import load_dotenv


# ============================================================
# CONFIGURAÇÕES
# ============================================================

load_dotenv()

DB_HOST = "aws-0-us-east-1.pooler.supabase.com"
DB_NAME = "postgres"
DB_USER = "postgres.lupssdmiwasyheolmkbr"
DB_PORT = "5432"
DB_PASS = os.getenv("DB_PASS")

if not DB_PASS:
    raise ValueError(
        "[GOLD] A variável DB_PASS não foi definida."
    )


# ============================================================
# LEITURA DA SILVER
# ============================================================

def read_silver() -> pd.DataFrame:
    """
    Lê os arquivos Parquet da camada Silver
    e retorna um único DataFrame.
    """

    raiz_projeto = Path(__file__).resolve().parents[3]

    caminho_silver = (
        raiz_projeto
        / "data"
        / "silver"
        / "cotacao"
    )

    arquivos = sorted(
        caminho_silver.rglob("*.parquet")
    )

    if not arquivos:
        raise FileNotFoundError(
            f"[GOLD] Nenhum Parquet encontrado em {caminho_silver}"
        )

    dataframes = [
        pd.read_parquet(arquivo)
        for arquivo in arquivos
    ]

    df = pd.concat(
        dataframes,
        ignore_index=True
    )

    if df.empty:
        raise ValueError(
            "[GOLD] A Silver não retornou registros."
        )

    print(
        f"[GOLD] Arquivos Silver lidos: {len(arquivos)}"
    )

    print(
        f"[GOLD] Registros carregados: {len(df)}"
    )

    return df


# ============================================================
# PREPARAÇÃO DA GOLD
# ============================================================

def preparar_gold(df: pd.DataFrame) -> list[dict]:
    """
    Prepara o histórico intradiário para a Gold.

    Remove somente observações duplicadas considerando:
    timestamp + code + codein.

    Mantém cotações diferentes dentro do mesmo dia.

    Converte os registros para tipos serializáveis
    pelo XCom do Airflow.
    """

    if df.empty:
        raise ValueError(
            "[GOLD] A Silver não retornou registros."
        )

    df = df.copy()

    colunas_obrigatorias = [
        "timestamp",
        "code",
        "codein"
    ]

    faltantes = [
        coluna
        for coluna in colunas_obrigatorias
        if coluna not in df.columns
    ]

    if faltantes:
        raise ValueError(
            f"[GOLD] Colunas ausentes: {faltantes}"
        )

    registros_antes = len(df)

    # --------------------------------------------------------
    # VALIDAÇÃO DOS DADOS
    # --------------------------------------------------------

    df["timestamp"] = pd.to_numeric(
        df["timestamp"],
        errors="coerce"
    )

    if df["timestamp"].isna().any():
        raise ValueError(
            "[GOLD] Existem timestamps inválidos."
        )

    if not df["timestamp"].between(
        0,
        253402300799
    ).all():
        raise ValueError(
            "[GOLD] Existem timestamps fora do intervalo válido."
        )

    if df[["code", "codein"]].isna().any().any():
        raise ValueError(
            "[GOLD] Existem códigos de moeda nulos."
        )

    # --------------------------------------------------------
    # TRATAMENTO DAS DATAS
    # --------------------------------------------------------

    # Timestamp Unix convertido para horário de Brasília
    data_hora = pd.to_datetime(
        df["timestamp"],
        unit="s",
        utc=True
    ).dt.tz_convert("America/Sao_Paulo")

    # Mantém data e horário completos
    df["create_date"] = data_hora
    df["data_referencia"] = data_hora

    # --------------------------------------------------------
    # DEDUPLICAÇÃO
    # --------------------------------------------------------

    df = df.drop_duplicates(
        subset=[
            "timestamp",
            "code",
            "codein"
        ],
        keep="last"
    )

    # Ordena cronologicamente
    df = df.sort_values(
        by="timestamp",
        ascending=True
    ).reset_index(drop=True)

    registros_depois = len(df)

    print(
        f"[GOLD] Registros antes: {registros_antes}"
    )

    print(
        f"[GOLD] Observações duplicadas removidas: "
        f"{registros_antes - registros_depois}"
    )

    print(
        f"[GOLD] Registros finais: {registros_depois}"
    )

    # --------------------------------------------------------
    # CONVERSÃO PARA XCOM
    # --------------------------------------------------------

    def normalizar_xcom(valor):

        if pd.isna(valor):
            return None

        if isinstance(valor, pd.Timestamp):
            return valor.isoformat()

        if hasattr(valor, "item"):
            return valor.item()

        return valor

    registros = [
        {
            coluna: normalizar_xcom(valor)
            for coluna, valor in registro.items()
        }
        for registro in df.to_dict(orient="records")
    ]

    print(
        f"[GOLD] Registros preparados para XCom: {len(registros)}"
    )

    return registros


# ============================================================
# ESCRITA NA GOLD / SUPABASE
# ============================================================

def write_gold(df: pd.DataFrame) -> int:
    """
    Grava o histórico intradiário na tabela Gold.

    Chave de unicidade:
    timestamp + code + codein.

    Se a observação já existir, não insere novamente.

    Retorna a quantidade de registros efetivamente inseridos.
    """

    if df.empty:
        print(
            "[GOLD] Nenhum registro encontrado."
        )
        return 0

    colunas = [
        "timestamp",
        "code",
        "codein",
        "name",
        "bid",
        "ask",
        "high",
        "low",
        "varBid",
        "pctChange",
        "create_date",
        "data_referencia",
    ]

    # --------------------------------------------------------
    # VALIDAÇÃO DAS COLUNAS
    # --------------------------------------------------------

    faltantes = [
        coluna
        for coluna in colunas
        if coluna not in df.columns
    ]

    if faltantes:
        raise ValueError(
            f"[GOLD] Colunas ausentes: {faltantes}"
        )

    df = df.copy()

    # --------------------------------------------------------
    # PADRONIZAÇÃO DOS TIPOS
    # --------------------------------------------------------

    df["timestamp"] = pd.to_numeric(
        df["timestamp"],
        errors="coerce"
    )

    if df["timestamp"].isna().any():
        raise ValueError(
            "[GOLD] Existem timestamps inválidos."
        )

    df["create_date"] = pd.to_datetime(
        df["create_date"],
        utc=True,
        errors="coerce"
    )

    df["data_referencia"] = pd.to_datetime(
        df["data_referencia"],
        utc=True,
        errors="coerce"
    )

    if df["create_date"].isna().any():
        raise ValueError(
            "[GOLD] Existem datas de criação inválidas."
        )

    if df["data_referencia"].isna().any():
        raise ValueError(
            "[GOLD] Existem datas de referência inválidas."
        )

    # --------------------------------------------------------
    # NORMALIZAÇÃO DOS VALORES
    # --------------------------------------------------------

    def normalizar_valor(valor):

        if pd.isna(valor):
            return None

        if isinstance(valor, pd.Timestamp):
            return valor.to_pydatetime()

        if hasattr(valor, "item"):
            return valor.item()

        return valor

    registros = [
        tuple(
            normalizar_valor(valor)
            for valor in linha
        )
        for linha in df[colunas].itertuples(
            index=False,
            name=None
        )
    ]

    if not registros:
        print(
            "[GOLD] Nenhum registro válido para gravação."
        )
        return 0

    # --------------------------------------------------------
    # SQL DE INSERÇÃO
    # --------------------------------------------------------

    sql = """
        INSERT INTO public.cotacao_dolar_gold (
            "timestamp",
            code,
            codein,
            name,
            bid,
            ask,
            high,
            low,
            "varBid",
            "pctChange",
            create_date,
            data_referencia
        )
        VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT ("timestamp", code, codein)
        DO NOTHING
        RETURNING id;
    """

    # --------------------------------------------------------
    # CONEXÃO E GRAVAÇÃO NO SUPABASE
    # --------------------------------------------------------

    with psycopg.connect(
        host=DB_HOST,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASS,
        port=DB_PORT,
        sslmode="require",
    ) as conn:

        with conn.cursor() as cursor:

            # Diagnóstico da conexão e do índice
            cursor.execute("""
                SELECT
                    current_database(),
                    current_schema(),
                    current_user,
                    to_regclass(
                        'public.uq_cotacao_dolar_gold'
                    )
            """)

            diagnostico = cursor.fetchone()

            print(
                "[GOLD] Diagnóstico da conexão:",
                diagnostico
            )

            # Insere individualmente e contabiliza
            # somente os registros realmente inseridos
            inseridos = 0

            for registro in registros:

                cursor.execute(
                    sql,
                    registro
                )

                resultado = cursor.fetchone()

                if resultado is not None:
                    inseridos += 1

    print(
        f"[GOLD] Registros recebidos: {len(registros)}"
    )

    print(
        f"[GOLD] Registros efetivamente inseridos: {inseridos}"
    )

    print(
        f"[GOLD] Registros ignorados por duplicidade: "
        f"{len(registros) - inseridos}"
    )

    return inseridos
