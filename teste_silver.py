import pandas as pd
from pathlib import Path

# Caminho da camada Silver
caminho = Path(
    "/home/renato/Documentos/projetos/cotacao_dolar/data/silver/cotacao/ano=2026/mes=11"
)

# Localizar arquivos Parquet
arquivos = list(caminho.glob("*.parquet"))

# Ler e juntar os arquivos
df = pd.concat(
    [pd.read_parquet(arquivo) for arquivo in arquivos],
    ignore_index=True
)

# Exibir resultado
print(f"Total de arquivos: {len(arquivos)}")
print(f"Total de registros: {len(df)}")
print(df.head(10).to_string(index=False))

# Exportar para CSV
arquivo_csv = caminho / "cotacao_silver_novembro_2026.csv"

df.to_csv(
    arquivo_csv,
    index=False,
    sep=";",
    encoding="utf-8-sig"
)

print(f"\nCSV exportado com sucesso: {arquivo_csv}")