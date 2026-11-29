
from pathlib import Path
import pandas as pd
from datetime import datetime


def read_bronze() -> pd.DataFrame:
    """
    Lê os arquivos Parquet da camada Bronze
    e retorna um único DataFrame.
    """

    # Raiz do projeto
    raiz_projeto = Path(__file__).resolve().parents[3]

    # Diretório Bronze
    caminho_bronze = (
        raiz_projeto
        / "data"
        / "bronze"
        / "cotacao"
    )

    # Localiza todos os arquivos Parquet
    arquivos = list(caminho_bronze.rglob("*.parquet"))

    if not arquivos:
        raise FileNotFoundError(
            f"Nenhum arquivo Parquet encontrado em {caminho_bronze}"
        )

    # Lê e consolida os arquivos
    dataframes = [
        pd.read_parquet(arquivo)
        for arquivo in arquivos
    ]

    df = pd.concat(dataframes, ignore_index=True)

    print(f"[SILVER] Arquivos lidos: {len(arquivos)}")
    print(f"[SILVER] Registros carregados: {len(df)}")

    return df


def tipar_cotacao(df: pd.DataFrame) -> pd.DataFrame:
    """
    Converte os tipos das colunas da cotação.
    """

    df = df.copy()

    colunas_numericas = [
        "bid",
        "ask",
        "high",
        "low",
        "varBid",
        "pctChange"
    ]

    colunas_obrigatorias = colunas_numericas + ["timestamp"]

    faltantes = [
        coluna for coluna in colunas_obrigatorias
        if coluna not in df.columns
    ]

    if faltantes:
        raise ValueError(
            f"Colunas ausentes na Bronze: {faltantes}"
        )

    # Conversão das colunas numéricas
    for coluna in colunas_numericas:
        df[coluna] = pd.to_numeric(
            df[coluna],
            errors="coerce"
        )

    # Conversão do timestamp para inteiro
    df["timestamp"] = pd.to_numeric(
        df["timestamp"],
        errors="coerce"
    ).astype("Int64")

    # Conversão do timestamp Unix para data/hora UTC
    df["data_referencia"] = pd.to_datetime(
        df["timestamp"],
        unit="s",
        utc=True
    )

    return df


def remover_duplicidades(
    df: pd.DataFrame
) -> pd.DataFrame:

    df = df.copy()

    colunas_chave = [
        "timestamp",
        "code",
        "codein"
    ]

    faltantes = [
        coluna for coluna in colunas_chave
        if coluna not in df.columns
    ]

    if faltantes:
        raise ValueError(
            f"Colunas necessárias ausentes: {faltantes}"
        )

    registros_antes = len(df)

    # Ordena pelo timestamp para identificar
    # a cotação mais recente de cada dia
    df = df.sort_values("timestamp")

    # Cria uma chave de data
    df["data_dia"] = pd.to_datetime(
        df["timestamp"],
        unit="s",
        utc=True
    ).dt.strftime("%Y-%m-%d")

    # Mantém somente a última cotação do dia
    df = (
        df.drop_duplicates(
            subset=["data_dia", "code", "codein"],
            keep="last"
        )
        .drop(columns=["data_dia"])
        .reset_index(drop=True)
    )

    registros_depois = len(df)

    print(
        f"[SILVER] Duplicidades removidas: "
        f"{registros_antes - registros_depois}"
    )

    return df

def write_silver(df: pd.DataFrame) -> Path:
    """
    Salva os dados tratados da camada Silver em Parquet,
    organizados por ano e mês.
    """

    # Raiz do projeto
    raiz_projeto = Path(__file__).resolve().parents[3]

    # Data e hora da gravação em UTC
    data_hora = datetime.utcnow()

    # Diretório Silver particionado
    caminho_silver = (
        raiz_projeto
        / "data"
        / "silver"
        / "cotacao"
        / f"ano={data_hora.year}"
        / f"mes={data_hora.month:02d}"
    )

    caminho_silver.mkdir(
        parents=True,
        exist_ok=True
    )

    # Nome único para o arquivo
    nome_arquivo = data_hora.strftime("%Y%m%d_%H%M%S")
    arquivo_silver = caminho_silver / f"cotacao_silver_{nome_arquivo}.parquet"

    # Grava os dados
    df.to_parquet(
        arquivo_silver,
        index=False
    )

    print(f"[SILVER] Arquivo salvo: {arquivo_silver}")
    print(f"[SILVER] Registros gravados: {len(df)}")

    return arquivo_silver