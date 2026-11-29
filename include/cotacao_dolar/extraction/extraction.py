import requests

# def extrair_cotacao():
#     import requests
#     url = "https://economia.awesomeapi.com.br/json/last/USD-BRL"
#     response = requests.get(url, timeout=30)
#     response.raise_for_status()
#     dados = response.json()
#     valor_dolar = float(dados["USDBRL"]["bid"])
#     print(f"[EXTRACT] Cotação do dólar: R$ {valor_dolar:.4f}")
#     return valor_dolar  

def extrair_cotacao():
    import requests

    url = "https://economia.awesomeapi.com.br/json/last/USD-BRL"

    response = requests.get(url, timeout=30)
    response.raise_for_status()

    dados = response.json()

    cotacao = dados["USDBRL"]
    print(cotacao)

    print(f"[EXTRACT] Cotação do dólar: R$ {float(cotacao['bid']):.4f}")

    return cotacao


  


