
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd


def write_bronze(dados: dict) -> Path:
    """
    Salva os dados originais da cotação em formato Parquet.
    """

    df = pd.DataFrame([dados])

    # Raiz do projeto
    raiz_projeto = Path(__file__).resolve().parents[3]

    # Data de ingestão
    data_ingestao = datetime.now(timezone.utc)

    # Diretório Bronze particionado por data
    caminho = (
        raiz_projeto
        / "data"
        / "bronze"
        / "cotacao"
        / f"ano={data_ingestao.year}"
        / f"mes={data_ingestao.month:02d}"
    )

    caminho.mkdir(parents=True, exist_ok=True)

    # Nome único do arquivo
    nome_arquivo = (
        f"cotacao_{data_ingestao.strftime('%Y%m%d_%H%M%S_%f')}.parquet"
    )

    arquivo = caminho / nome_arquivo

    # Persistência Parquet
    df.to_parquet(arquivo, engine="pyarrow", index=False)

    print(f"[BRONZE] Arquivo salvo: {arquivo}")

    return arquivo
