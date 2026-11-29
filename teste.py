
from include.cotacao_dolar.extraction.extraction import extrair_cotacao
from include.cotacao_dolar.bronze.bronze import write_bronze

# Extração
dados = extrair_cotacao()

# Persistência Bronze
arquivo = write_bronze(dados)

print(f"\nArquivo gerado: {arquivo}")
