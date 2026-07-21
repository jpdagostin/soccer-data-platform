<div align="center">

# Brasileirão Data Platform

### Plataforma de dados end-to-end sobre o Campeonato Brasileiro de Futebol

*Processamento **batch** (histórico de temporadas) + **streaming** (simulação de eventos em tempo real), seguindo a arquitetura em camadas Bronze / Silver / Gold adotada como padrão de mercado em engenharia de dados.*

[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-Orquestração-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![dbt](https://img.shields.io/badge/dbt-Transformação-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Lakehouse-00ADD8?logo=delta&logoColor=white)](https://delta.io/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![License](https://img.shields.io/badge/license-MIT-lightgrey)](#)

</div>

<br>

O objetivo do projeto é reproduzir, em escala reduzida, o mesmo tipo de arquitetura usada em ambientes corporativos de dados: **orquestração, processamento distribuído, streaming, modelagem analítica, qualidade de dados e entrega contínua.**

<br>

## Sumário

- [Arquitetura](#arquitetura)
- [Stack utilizada](#stack-utilizada)
- [Fonte de dados](#fonte-de-dados)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Pipeline batch](#pipeline-batch--passo-a-passo)
- [Pipeline streaming](#pipeline-streaming--passo-a-passo)
- [CI/CD](#cicd)
- [Como rodar localmente](#como-rodar-localmente)
- [Resultados](#resultados)
- [Próximos passos](#próximos-passos)
- [Autor](#autor)

<br>

## Arquitetura

**Fluxo batch**

```mermaid
flowchart TD
    A["Fonte de Dados<br/><sub>histórico Brasileirão</sub>"] --> B["Airflow<br/><sub>orquestração</sub>"]
    B --> C["BRONZE<br/><sub>dado bruto em .parquet · GCS / S3</sub>"]
    C -- "PySpark: limpeza e padronização" --> D["SILVER<br/><sub>Delta Lake · dados limpos e conformados</sub>"]
    D -- "dbt: transformação" --> E["GOLD<br/><sub>marts analíticos · classificação, artilheiros,<br/>mandante × visitante</sub>"]
    E --> F["Power BI<br/><sub>dashboard</sub>"]

    classDef source fill:#374151,stroke:#9ca3af,color:#fff
    classDef orchestrator fill:#017CEE,stroke:#0369a1,color:#fff
    classDef bronze fill:#a15c2e,stroke:#7c4a24,color:#fff
    classDef silver fill:#6b7280,stroke:#4b5563,color:#fff
    classDef gold fill:#d4a017,stroke:#a17c0f,color:#111
    classDef consumer fill:#F2C811,stroke:#a17c0f,color:#111

    class A source
    class B orchestrator
    class C bronze
    class D silver
    class E gold
    class F consumer
```

**Fluxo streaming**

```mermaid
flowchart LR
    P["Producer<br/><sub>simula eventos de<br/>partida ao vivo</sub>"] -- "publica" --> K["Kafka<br/><sub>tópico de eventos</sub>"]
    K -- "consome em micro-batches" --> S["Spark Structured<br/>Streaming"]
    S --> DL["Delta Lake<br/><sub>tabela de eventos ao vivo</sub>"]
    DL --> PBI["Power BI<br/><sub>painel “ao vivo”</sub>"]

    classDef producer fill:#3776AB,stroke:#28578a,color:#fff
    classDef kafka fill:#231F20,stroke:#000,color:#fff
    classDef spark fill:#E25A1C,stroke:#b8481a,color:#fff
    classDef silver fill:#6b7280,stroke:#4b5563,color:#fff
    classDef consumer fill:#F2C811,stroke:#a17c0f,color:#111

    class P producer
    class K kafka
    class S spark
    class DL silver
    class PBI consumer
```

<br>

## Stack utilizada

| Categoria                          | Ferramenta                                   |
| :---------------------------------- | :-------------------------------------------- |
| Linguagem                           | Python, SQL                                   |
| Processamento distribuído           | Apache Spark / PySpark                        |
| Streaming                           | Apache Kafka + Spark Structured Streaming     |
| Orquestração                        | Apache Airflow                                |
| Ambiente de execução / lakehouse    | Databricks                                    |
| Formato de armazenamento            | Parquet (bronze), Delta Lake (silver/gold)    |
| Transformação analítica             | dbt                                           |
| Cloud                               | GCP (GCS + BigQuery) ou AWS (S3 + Redshift)   |
| Visualização                        | Power BI                                      |
| Infraestrutura como código          | Terraform (opcional)                          |
| Versionamento                       | Git                                           |
| CI/CD                               | GitHub Actions                                |
| Containerização                     | Docker / Docker Compose                       |

<br>

## Fonte de dados

- Histórico de partidas do Campeonato Brasileiro via [Base dos Dados](https://basedosdados.org/) ou dataset público de Campeonato Brasileiro no Kaggle
- Eventos de partida (gols, cartões, substituições) simulados a partir de partidas já finalizadas, para alimentar o fluxo de streaming

<br>

## Estrutura do repositório

```
brasileirao-data-platform/
├── README.md
├── docker-compose.yml              # sobe Airflow + Kafka localmente
├── requirements.txt
├── dags/
│   └── brasileirao_batch_dag.py    # orquestra bronze → silver → gold
├── streaming/
│   ├── producer.py                 # simula eventos e publica no Kafka
│   └── spark_streaming_job.py      # consome o tópico e grava no Delta Lake
├── src/
│   ├── bronze_to_silver.py         # PySpark: limpeza e padronização
│   └── utils/
├── dbt_project/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_partidas.sql
│   │   └── marts/
│   │       ├── fct_classificacao.sql
│   │       ├── fct_artilheiros.sql
│   │       └── fct_mandante_visitante.sql
│   └── tests/
├── terraform/                      # provisionamento opcional de infra
│   ├── main.tf
│   └── variables.tf
├── .github/
│   └── workflows/
│       └── ci.yml                  # roda dbt test + lint a cada push/PR
└── docs/
    └── arquitetura.png
```

<br>

## Pipeline batch — passo a passo

1. **Ingestão (Bronze)** — Airflow dispara a extração do histórico de partidas, salvando os dados brutos em formato `.parquet` num bucket (GCS ou S3).
2. **Processamento (Silver)** — um job PySpark lê o parquet, trata inconsistências (times com nomes diferentes entre temporadas, datas, valores nulos) e grava o resultado como tabela Delta Lake.
3. **Modelagem analítica (Gold)** — o dbt lê a camada silver (via Databricks SQL ou BigQuery) e constrói os marts finais:
   - Classificação por rodada
   - Desempenho como mandante x visitante
   - Ranking de artilheiros
4. **Testes de qualidade** — dbt tests (`not_null`, `unique`, `relationships`) garantem a integridade dos marts antes da publicação.
5. **Consumo** — Power BI conecta diretamente na camada gold.

<br>

## Pipeline streaming — passo a passo

1. Um script Python (`producer.py`) "replaya" eventos de uma partida já finalizada como se estivessem acontecendo agora, publicando mensagens no Kafka (gol, cartão, minuto, time).
2. O Spark Structured Streaming consome o tópico em micro-batches, calcula métricas (placar ao vivo, cartões acumulados por partida) e grava numa tabela Delta Lake dedicada.
3. O Power BI lê essa tabela para alimentar um painel "ao vivo", atualizado periodicamente.

<br>

## CI/CD

O workflow do GitHub Actions (`.github/workflows/ci.yml`) roda automaticamente a cada push ou pull request:

- Lint do código Python/PySpark
- Execução de `dbt test` sobre os modelos
- *(Opcional)* validação do plano do Terraform com `terraform plan`

<br>

## Como rodar localmente

```bash
# clonar o repositório
git clone https://github.com/<seu-usuario>/brasileirao-data-platform.git
cd brasileirao-data-platform

# subir Airflow + Kafka localmente
docker-compose up -d

# instalar dependências Python
pip install -r requirements.txt

# rodar o job de ingestão bronze → silver
python src/bronze_to_silver.py

# rodar os modelos dbt
cd dbt_project
dbt run
dbt test

# iniciar a simulação de streaming
python streaming/producer.py
python streaming/spark_streaming_job.py
```

<br>

## Resultados

- Dashboard batch: classificação, artilheiros e desempenho mandante x visitante por temporada
- Dashboard streaming: placar e eventos ao vivo simulados
- Cobertura de testes de qualidade de dado na camada gold via dbt

> *(adicionar aqui prints ou gif do Power BI quando o projeto estiver rodando)*

<br>

## Próximos passos

- [ ] Adicionar modelo preditivo simples (probabilidade de vitória com base em histórico)
- [ ] Provisionar infraestrutura completa via Terraform na nuvem (GCP ou AWS)
- [ ] Adicionar monitoramento de qualidade de dado com alertas

<br>

## Autor

<div align="center">

**João Pedro D'Agostin**
Data Engineer

[![LinkedIn](https://img.shields.io/badge/LinkedIn-0A66C2?logo=linkedin&logoColor=white)](https://linkedin.com/in/jpdagostin)
[![GitHub](https://img.shields.io/badge/GitHub-181717?logo=github&logoColor=white)](https://github.com/jpdagostin)

</div>
