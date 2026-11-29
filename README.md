# 💵 Projeto Cotação do Dólar — Pipeline ETL e Dashboards

## Sobre o projeto

Este projeto tem como objetivo coletar e acompanhar a cotação do dólar em relação ao real (USD/BRL), utilizando um pipeline ETL desenvolvido em Python e orquestrado pelo Apache Airflow.

A solução utiliza a arquitetura Medallion para organizar os dados em diferentes etapas de processamento, desde a coleta até a disponibilização para análises.

O projeto também conta com dashboards no Grafana e no Looker Studio, permitindo visualizar a evolução da cotação e suas variações percentuais.

## Arquitetura do projeto

O fluxo de dados segue as seguintes etapas:

```text
       AwesomeAPI
           |
           v
      EXTRAÇÃO
        Python
           |
           v
     BRONZE (Parquet)
    Dados originais
           |
           v
     SILVER (Parquet)
  Tipagem e deduplicação
           |
           v
       GOLD
   PostgreSQL / Supabase
           |
           v
     VIEW SQL (LAG)
           |
           v
    DASHBOARDS
    /          \
 Grafana    Looker Studio
```

## Camadas de dados

**🥉 Bronze**

- Recebe os dados diretamente da API.
- Armazena os dados originais em arquivos Parquet.
- Organiza os arquivos por ano e mês.

**🥈 Silver**

- Realiza a tipagem das colunas.
- Trata os dados coletados.
- Remove duplicidades, mantendo a última cotação de cada dia.
- Armazena os dados tratados em Parquet.

**🥇 Gold**

- Consolida os dados da Silver.
- Realiza validações e prepara os registros para gravação.
- Disponibiliza os dados no PostgreSQL, hospedado no Supabase.

## Orquestração com Apache Airflow

O Apache Airflow é responsável por organizar e executar as etapas do pipeline ETL.

A DAG `pipeline_etl_cotacao` coordena as tarefas de extração, leitura, transformação e gravação dos dados.

O agendamento está configurado para duas execuções diárias, às 08h e às 18h, conforme o fuso horário configurado no Airflow.

## Análise dos dados

No PostgreSQL, foi criada uma VIEW utilizando a função SQL `LAG()` para recuperar valores anteriores e calcular as variações das cotações.

Essa estrutura facilita o consumo dos dados e permite realizar análises sem precisar repetir os cálculos em cada consulta.

### Grafana

Dashboard para acompanhar a evolução da cotação do dólar e visualizar indicadores de preço e variação.

<!-- Adicione aqui a imagem do dashboard Grafana -->

### Looker Studio

Dashboard complementar para analisar as variações percentuais da cotação ao longo dos dias.

<!-- Adicione aqui a imagem do dashboard Looker Studio -->

## Tecnologias utilizadas

- **Python:** extração e processamento dos dados.
- **Apache Airflow:** orquestração e agendamento do pipeline.
- **Docker:** execução do ambiente.
- **Pandas:** manipulação e transformação dos dados.
- **Parquet:** armazenamento das camadas Bronze e Silver.
- **PostgreSQL / Supabase:** armazenamento da camada Gold.
- **SQL:** consultas analíticas e função `LAG()`.
- **Grafana:** visualização e acompanhamento dos indicadores.
- **Looker Studio:** construção de dashboards para análise.
- **Git e GitHub:** versionamento do projeto.

## Organização do projeto

```text
cotacao_dolar/
├── dags/
│   └── dag_cotacao_dolar.py
│
├── include/
│   └── cotacao_dolar/
│       ├── extraction/
│       ├── bronze/
│       ├── silver/
│       ├── transformation/
│       ├── validation/
│       ├── gold/
│       ├── loading/
│       └── utils/
│
├── tests/
├── data/
│   ├── bronze/
│   └── silver/
│
├── Dockerfile
├── docker-compose.override.yml
├── requirements.txt
└── README.md
```

## Aprendizados e objetivos

Este projeto representa uma evolução prática dos meus estudos em Engenharia de Dados e Business Intelligence.

Durante o desenvolvimento, trabalhei com:

- Consumo de API e automação da coleta de dados.
- Organização de pipelines utilizando arquitetura Medallion.
- Modularização de funções e orquestração com Airflow.
- Armazenamento e integração com PostgreSQL.
- Consultas SQL para análise de variações.
- Construção de dashboards para transformar dados em informações visuais.

O projeto continua em evolução, com foco em aprimorar a organização, o processamento e a análise dos dados.
