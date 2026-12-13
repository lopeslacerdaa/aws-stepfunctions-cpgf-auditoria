# CPGF GovSpend — Auditoria Automatizada Serverless na AWS (Step Functions)

Arquitetura **100% serverless e orientada a eventos** na AWS (`us-east-1`, conta `910149519451`) para ingestão, normalização, controle paramétrico, detecção estatística de anomalias e notificação executiva de despesas do **Cartão de Pagamento do Governo Federal (CPGF)** ao longo de **12 meses consolidados (`2025/11` a `2026/10`)**.

O projeto aplica orquestração explícita com **AWS Step Functions** para desacoplar controle de fluxo, tratamento de falhas e mensageria da lógica de processamento, auditando **175.550 transações (R$ 136.385.087,51)** em **1.269 Unidades Gestoras** dentro do orçamento monitorado pelo **AWS Budgets** e sob taxonomia FinOps (`Project=cpgf-govspend`, `Env=dev`, `Owner=Administrator`, `Layer=<camada>`).

---

## Problema de Negócio e Visão de Implantação

Auditorias tradicionais em cartões corporativos e suprimentos de fundos sofrem com três gargalos operacionais:

1. **Revisão tardia e manual:** extratos mensais heterogêneos (`latin-1`/`utf-8`, formatação monetária brasileira) exigem tratamento manual antes de qualquer triagem de conformidade.
2. **Falsos positivos por regras estáticas:** cortes arbitrários geram ruído operacional elevado — na base de calibração (`2025/11`), regras preliminares produziram **187 falsos alertas** em compras internacionais (`documento = -1`) e **646 apontamentos** de baixo valor em compras nacionais.
3. **Falta de rastreabilidade e isolamento de falhas:** lógicas de retry, fallback e alerta embutidas dentro de scripts impedem auditoria visual ponta a ponta e dificultam ajustes de alçada por Unidade Gestora (UG).

---

## Arquitetura e Fluxo Orientado a Eventos

```mermaid
flowchart LR
    S3Raw["Amazon S3<br/>01-raw/incoming/*.csv"] -->|Object Created| EB["Amazon EventBridge<br/>cpgf-s3-incoming-trigger"]
    EB -->|StartExecution| SFN["AWS Step Functions (Standard)<br/>cpgf-auditoria-pipeline"]

    subgraph Orquestracao ["Maquina de Estados (cpgf-auditoria-pipeline)"]
        Norm["ValidarNormalizarCPGF<br/>(Lambda cpgf-normalizar)"] --> Aggr["AgregarRefinedCPGF<br/>(Lambda cpgf-agregar)"]
        Aggr --> Choice{"AvaliarAnomalias<br/>$.total_anomalias > 0"}
        Choice -->|Sim| SNSOk["NotificarAnomaliasSNS<br/>(Amazon SNS)"] --> EndOk["ConcluidoComAlertas"]
        Choice -->|Nao| EndClean["ConcluidoSemAnomalias"]
        Norm -->|Catch States.ALL| SNSFail["NotificarFalhaSNS<br/>(Amazon SNS)"] --> EndFail["EncerrarComFalha"]
        Aggr -->|Catch States.ALL| SNSFail
    end

    SFN --> Norm
    Norm <--> DDB[("Amazon DynamoDB<br/>cpgf-ug-controle")]
    Norm --> S3Trusted["S3 02-trusted/<br/>NDJSON .json.gz"]
    Norm --> S3Hist["S3 01-raw/historical/"]
    Norm --> S3Quar["S3 04-quarantine/"]
    Aggr --> S3Ref["S3 03-refined/<br/>resumo_ug & anomalias_detalhe"]
    SFN -->|Logs ALL| CW["CloudWatch Logs<br/>/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs"]
    S3Trusted --> Athena["Amazon Athena<br/>Banco cpgf_govspend"]
```

![Grafo de Execucao no AWS Step Functions](docs/assets/11_sfn_inspetor_grafo_sucesso.png)

![Fluxo de Resiliencia e Quarentena no Step Functions](docs/assets/12_sfn_inspetor_grafo_falha.png)

### Componentes Implantados

| Camada (`Layer`) | Serviço AWS | Recurso / Identificador | Responsabilidade |
| :--- | :--- | :--- | :--- |
| `storage` | Amazon S3 | `govspend-cpgf-datalake-9451` | Data Lake em camadas (`01-raw/`, `02-trusted/`, `03-refined/`, `04-quarantine/`) com notificações EventBridge ativadas |
| `trigger` | Amazon EventBridge | `cpgf-s3-incoming-trigger` | Regra no barramento `default` filtrando `Object Created` em `01-raw/incoming/*.csv` ([regra JSON](infra/eventbridge_s3_incoming_trigger.json)) |
| `orchestration` | AWS Step Functions | `cpgf-auditoria-pipeline` | Máquina de estados `Standard` com `Retry` exponencial (`MaxAttempts: 2`), `Catch` global, `Choice` e integração nativa SNS ([definição ASL](infra/cpgf_auditoria_pipeline.asl.json)) |
| `compute` | AWS Lambda | `cpgf-normalizar` (256 MB, 2 min) | Validação de esquema, decodificação CSV, autocadastro/consulta no DynamoDB, aplicação das 4 regras calibradas, saída `.json.gz` particionada, quarentena e arquivamento ([código](src/cpgf_normalizar.py)) |
| `refinement` | AWS Lambda | `cpgf-agregar` (256 MB, 1 min) | Consolidação de KPIs por UG, detalhamento de anomalias em `03-refined/` e montagem do boletim executivo para o SNS ([código](src/cpgf_agregar.py)) |
| `control` | Amazon DynamoDB | `cpgf-ug-controle` (1 RCU / 1 WCU) | Chave `codigo_ug` (String); parâmetros dinâmicos por UG (`status_auditoria`, `limite_saque=1000`, `limite_transacao=4800`, `origem_cadastro=AUTO_INGESTAO`) |
| `observability` | SNS & CloudWatch | `cpgf-compliance-alerts` & `/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs` | Alertas executivos mensais e notificações técnicas de falha por e-mail; auditoria completa de transições de estado (`ALL`) |
| `security` | AWS IAM | `Lambda-CPGF-Role`, `StepFunctions-CPGF-Role`, `EventBridge-StartSFN-Role` / `Amazon_EventBridge_Invoke_Step_Functions_1063641269` | Papéis dedicados sob privilégio mínimo ([IAM Lambda](infra/iam_lambda_cpgf_role.json), [IAM SFN](infra/iam_stepfunctions_cpgf_role.json), [IAM EventBridge](infra/iam_eventbridge_startsfn_role.json)) |

---

## Decisões de Engenharia, Segurança e FinOps

- **AWS Lambda vs. EC2/ECS e AWS Glue:** para lotes mensais de ~2,6 mil a ~22 mil transações e ociosidade superior a 99% do mês, o Lambda elimina custos fixos de servidores 24/7 e evita o *cold start* de 1–3 minutos e a cobrança por DPU-hora de clusters Spark no Glue, concluindo execuções ponta a ponta entre **8,276s e 30,686s** dentro do Free Tier. A divisão em `cpgf-normalizar` e `cpgf-agregar` garante que falhas de formatação de relatório não interrompam a persistência em `02-trusted/`.
- **Prevenção de Loops no EventBridge e Fadiga de Alertas:** o padrão curinga restrito a `01-raw/incoming/*.csv` impede re-disparos infinitos quando as Lambdas gravam em `01-raw/historical/`, `02-trusted/`, `03-refined/` ou `04-quarantine/`, enquanto o estado `Choice` (`AvaliarAnomalias`) evita notificações desnecessárias quando não há desvios.
- **Step Functions Standard para Compliance:** garante semântica *exactly-once*, histórico visual de entrada/saída por estado e *Redrive* em caso de incidente — adequado a fluxos de auditoria financeira.
- **Resiliência sem Multiplicação de Custos:** `Retry` moderado (`IntervalSeconds: 2`, `MaxAttempts: 2`, `BackoffRate: 2`) apenas para exceções transitórias de serviço Lambda, combinado a `Catch` global (`States.ALL`) que isola falhas de esquema em `04-quarantine/` e dispara alerta imediato via SNS.
- **Parametrização Dinâmica e Cache em Memória (`cache_ugs`):** o dicionário em memória evita leituras repetidas no DynamoDB (`1 RCU / 1 WCU`) para múltiplas transações da mesma UG, enquanto limites individuais ficam desacoplados do código (incluindo fallback transparente em `cpgf-normalizar` para registros iniciais com `limite_transacao = 5000`).
- **Privilégio Mínimo no IAM:** papéis com escopo restrito aos ARNs dos recursos do projeto (`s3:DeleteObject` restrito a `01-raw/incoming/*` na `CPGF-Lambda-Policy`, invocação apenas de `function:cpgf-*` e publicação exclusiva no tópico `cpgf-compliance-alerts`).
- **Governança FinOps e Free Tier:** todas as camadas carregam tags `Project=cpgf-govspend`, `Env=dev`, `Owner=Administrator` e `Layer=<camada>`, monitoradas pelo orçamento `My Monthly Cost Budget` (`US$ 20,00`, gasto atual de `US$ 0,50` / `2,52%` em dezembro/2026 e previsto de `US$ 2,22`, status `Íntegro`).

![Controle Parametrico por UG no DynamoDB](docs/assets/14_dynamodb_ug_controle.png)

![Painel AWS Budgets e Controle FinOps](docs/assets/33_aws_budgets_visao_geral.png)

---

## Inteligência Analítica, Calibração Empírica e Série Histórica

### 1. Calibração Estatística Inicial no Amazon Athena (`2025/11`)

Sobre a base de calibração de **novembro/2025** (`16.941` transações totalizando **R$ 12.577.197,37**), as consultas no Amazon Athena (banco `cpgf_govspend`) fundamentaram as quatro regras de auditoria implementadas na função `cpgf-normalizar`:

1. **Distribuição Estatística e Percentis por Modalidade ([SQL 02](sql/02_distribuicao_percentis_modalidade.sql) | [CSV](data/processed/02%20-%20An%C3%A1lise%20Estat%C3%ADstica%20de%20Distribui%C3%A7%C3%A3o%20e%20Percentis%20por%20Modalidade.csv)):**
   - **Compra nacional (`COMPRA A/V - R$ - APRES`):** P99 de `R$ 4.767,44` → corte calibrado em **R$ 4.800,00** (`COMPRA_NACIONAL_ACIMA_LIMITE`).
   - **Despesa sigilosa:** P99 de `R$ 8.708,34` → corte calibrado em **R$ 8.700,00** (`SIGILOSO_ACIMA_LIMITE`).
   - **Saque nacional (`SAQUE CASH/ATM BB`) e internacional (`SAQUE - INT$ - APRES`):** teto bancário de **R$ 1.000,00** no nacional e P90 de `R$ 4.340,72` no internacional → cortes de **R$ 1.000,00** e **R$ 4.350,00** (`SAQUE_ACIMA_LIMITE`).
2. **Diagnóstico de Sensibilidade e Redução de Falsos Positivos ([SQL 03](sql/03_sensibilidade_regras_preliminares.sql) | [CSV](data/processed/03%20-%20Diagn%C3%B3stico%20de%20Sensibilidade%20das%20Regras%20Preliminares.csv)):** identificou **187 falsos positivos** em compras internacionais causados pelo código `-1` de estabelecimentos estrangeiros e **646 alertas** de baixo valor (mediana `R$ 472,33`) em compras nacionais, motivando restringir `FAVORECIDO_NAO_IDENTIFICADO_RELEVANTE` a compras nacionais não sigilosas com documento `-1` acima de **R$ 1.450,00**.
3. **Perfil por UG ([SQL 04](sql/04_perfil_gastos_dispersao_ug.sql) | [CSV](data/processed/04%20-%20Perfil%20de%20Gastos%2C%20Percentis%20e%20Dispers%C3%A3o%20Interna%20por%20Unidade%20Gestora.csv)) e Homogeneidade Intra-UG ([SQL 05](sql/05_homogeneidade_intra_ug.sql) | [CSV](data/processed/05%20-%20Consolida%C3%A7%C3%A3o%20de%20Homogeneidade%20Intra-UG.csv)):** das **339 UGs** avaliadas (`>= 10` transações), **149 (43,95%)** operam com baixa dispersão (`CV <= 1,0`), apresentando mediana das medianas de **R$ 308,21**, mediana do P90 em **R$ 1.010,17**, mediana do P95 em **R$ 1.447,39** e `CV` mediano de **1,04**, validando o limite de `R$ 1.450,00` e a parametrização por UG no DynamoDB.

### 2. Resultado Consolidado da Série Histórica (`2025/11` a `2026/10`)

Após a ingestão automática de todos os 12 meses, a consulta consolidada no Amazon Athena ([SQL 01](sql/01_auditoria_integridade_sigilo_favorecidos.sql) | [CSV](data/processed/01%20-%20Auditoria%20de%20Integridade%2C%20Sigilo%20e%20Classifica%C3%A7%C3%A3o%20de%20Favorecidos.csv)) varreu apenas **4,92 MB** em **810 ms**, comprovando:
- **175.550 transações auditadas** e **R$ 136.385.087,51** movimentados em **1.269 Unidades Gestoras distintas**.
- **3.559 anomalias sinalizadas** ao longo dos 12 meses (**2,03%** da base total), entregues via boletins executivos mensais no Amazon SNS ([ver caixa de entrada completa](docs/assets/30_sns_caixa_entrada_12_meses.jpg)).
- **Teste controlado de falha de esquema (`teste_falha_schema.csv`):** interrompido em **0,526s**, arquivo isolado em `04-quarantine/teste_falha_schema.csv`, desviado via `Catch #1` para `NotificarFalhaSNS -> EncerrarComFalha` com notificação por e-mail confirmada.

| Categoria de Favorecido | Sigiloso | Transações | Volume Total (R$) | Menor Valor (R$) | Maior Valor (R$) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `CNPJ` | Não | 100.835 | 59.213.187,86 | 0,03 | 52.343,80 |
| `SIGILOSO` | Sim | 45.918 | 53.300.871,19 | 2,00 | 187.046,80 |
| `SAQUE_ATM` | Não | 14.164 | 9.743.622,39 | 2,00 | 20.000,00 |
| `SEM_INFORMACAO` | Não | 8.829 | 9.029.303,08 | 0,17 | 98.564,82 |
| `CPF_MASCARADO` | Não | 5.804 | 5.098.102,99 | 0,07 | 29.000,00 |
| **Total Consolidado (12 meses)** | — | **175.550** | **136.385.087,51** | — | — |

![Consulta Consolidada dos 12 Meses no Amazon Athena](docs/assets/15_athena_consulta_consolidada.png)

![Boletins Mensais e Alerta de Falha via Amazon SNS](docs/assets/30_sns_caixa_entrada_12_meses.jpg)

---

## Evidências de Execução (`docs/assets/`)

| # | Etapa / Recurso AWS | Descrição | Evidência Visual |
| :---: | :--- | :--- | :---: |
| 01 | **Amazon S3 (Camadas)** | Raiz de `govspend-cpgf-datalake-9451` (`01-raw/`, `02-trusted/`, `03-refined/`, `04-quarantine/`) | [Ver captura](docs/assets/01_s3_bucket_camadas.png) |
| 02 | **Amazon S3 (EventBridge)** | Notificações do Amazon EventBridge habilitadas (`Ativar`) no bucket | [Ver captura](docs/assets/02_s3_eventbridge_ativado.png) |
| 03 | **Amazon S3 (`historical/`)** | Todos os 12 CSVs mensais arquivados (`202511_CPGF.csv` a `202610_CPGF.csv`) | [Ver captura](docs/assets/03_s3_raw_historical_completo.png) |
| 04 | **Amazon S3 (`02-trusted/` Anos)** | Partições Hive `ano_extrato=2025/` e `ano_extrato=2026/` | [Ver captura](docs/assets/04_s3_trusted_anos.png) |
| 05 | **Amazon S3 (`02-trusted/` 2026)** | Partições mensais `mes_extrato=01/` a `mes_extrato=10/` em `ano_extrato=2026/` | [Ver captura](docs/assets/05_s3_trusted_2026_meses.png) |
| 06 | **Amazon S3 (`03-refined/`)** | Prefixos `anomalias_detalhe/` e `resumo_ug/` | [Ver captura](docs/assets/06_s3_refined_particoes.png) |
| 07 | **Amazon S3 (`resumo_ug`)** | Artefato `resumo_ug_202512.json` gerado na partição `2025/12` | [Ver captura](docs/assets/07_s3_refined_resumo_ug_202512.png) |
| 08 | **Amazon EventBridge (Regra)** | Padrão JSON filtrando `01-raw/incoming/*.csv` em `cpgf-s3-incoming-trigger` | [Ver captura](docs/assets/08_eventbridge_padrao_eventos.png) |
| 09 | **Amazon EventBridge (Destino)** | Destino apontando para `cpgf-auditoria-pipeline` | [Ver captura](docs/assets/09_eventbridge_destino_sfn.png) |
| 10 | **Step Functions (Execuções)** | Lista completa com 12 execuções (`11` `Com êxito` + `1` `Com falha`) | [Ver captura](docs/assets/10_sfn_execucoes_lista.png) |
| 11 | **Step Functions (Grafo Verde)** | Inspetor de Gráfico concluindo em `ConcluidoComAlertas` | [Ver captura](docs/assets/11_sfn_inspetor_grafo_sucesso.png) |
| 12 | **Step Functions (Grafo de Falha)** | Desvio de `teste_falha_schema.csv` pelo `Catch #1` → `NotificarFalhaSNS` → `EncerrarComFalha` | [Ver captura](docs/assets/12_sfn_inspetor_grafo_falha.png) |
| 13 | **Amazon S3 (`04-quarantine/`)** | Objeto `teste_falha_schema.csv` isolado em quarentena | [Ver captura](docs/assets/13_s3_quarantine_teste_falha.png) |
| 14 | **Amazon DynamoDB** | Itens autocadastrados em `cpgf-ug-controle` (`AUTO_INGESTAO`) | [Ver captura](docs/assets/14_dynamodb_ug_controle.png) |
| 15 | **Amazon Athena (Consolidada)** | Consulta 01 sobre todos os 12 meses (`60` linhas, `4,92 MB` lidos em `810 ms`) | [Ver captura](docs/assets/15_athena_consulta_consolidada.png) |
| 16 | **Amazon Athena (Totais Gerais)** | `175.550` transações, `R$ 136.385.087,51`, `1.269` UGs, `3.559` anomalias, `45.918` sigilosas | [Ver captura](docs/assets/16_athena_totais_gerais.png) |
| 17 | **AWS IAM (Papéis)** | Lista de funções IAM dedicadas da solução | [Ver captura](docs/assets/17_iam_roles_lista.png) |
| 18 | **AWS IAM (`Lambda-CPGF-Role`)** | Resumo e políticas anexadas à execução Lambda | [Ver captura](docs/assets/18_iam_role_lambda.png) |
| 19 | **AWS IAM (Políticas Lambda)** | JSON de privilégio mínimo em `CPGF-Lambda-DynamoDB-Policy` e demais políticas inline | [Ver captura](docs/assets/19_iam_role_lambda_politicas.png) |
| 20 | **AWS IAM (`StepFunctions-CPGF-Role`)** | Resumo e `CPGF-StepFunctions-Policy` | [Ver captura](docs/assets/20_iam_role_stepfunctions.png) |
| 21 | **AWS IAM (Política SFN)** | JSON de invocação Lambda, DynamoDB, SNS e logs no Step Functions | [Ver captura](docs/assets/21_iam_role_stepfunctions_politica.png) |
| 22 | **AWS IAM (`EventBridge-StartSFN-Role`)** | Política `CPGF-EventBridge-Policy` restrita a `states:StartExecution` | [Ver captura](docs/assets/22_iam_role_eventbridge.png) |
| 23 | **AWS IAM (Role Ativa do Gatilho)** | `Amazon_EventBridge_Invoke_Step_Functions_1063641269` vinculada à regra | [Ver captura](docs/assets/23_iam_role_eventbridge_ativa.png) |
| 24 | **CloudWatch Logs (Sucesso)** | Timeline completa de execução em `/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs` | [Ver captura](docs/assets/24_cloudwatch_logs_sucesso_tabela.png) |
| 25 | **CloudWatch Logs (Início)** | Eventos JSON `ExecutionStarted` e `TaskStateEntered` | [Ver captura](docs/assets/25_cloudwatch_logs_sucesso_inicio.png) |
| 26 | **CloudWatch Logs (Fim)** | Eventos JSON `SucceedStateExited` e `ExecutionSucceeded` | [Ver captura](docs/assets/26_cloudwatch_logs_sucesso_fim.png) |
| 27 | **CloudWatch Logs (Erro Schema)** | Eventos `TaskFailed` e `TaskStateExited` com `ValueError` | [Ver captura](docs/assets/27_cloudwatch_logs_falha_erro.png) |
| 28 | **CloudWatch Logs (SNS & Fail)** | Publicação `NotificarFalhaSNS` (`HttpStatusCode: 200`) e `ExecutionFailed` | [Ver captura](docs/assets/28_cloudwatch_logs_falha_sns.png) |
| 29 | **Amazon SNS (Tópico)** | Tópico `cpgf-compliance-alerts` com assinatura por e-mail `Confirmado` | [Ver captura](docs/assets/29_sns_topico_assinatura.png) |
| 30 | **Amazon SNS (Caixa de Entrada)** | Todos os 12 boletins mensais (`11/2025`–`10/2026`) + alerta de falha | [Ver captura](docs/assets/30_sns_caixa_entrada_12_meses.jpg) |
| 31 | **Amazon SNS (Boletim `10/2026`)** | E-mail executivo de auditoria `10/2026` (`379` anomalias e Top 5 UGs) | [Ver captura](docs/assets/31_sns_email_boletim_202610.jpg) |
| 32 | **Amazon SNS (Alerta de Falha)** | E-mail técnico `[CPGF GovSpend] FALHA na execucao do pipeline` | [Ver captura](docs/assets/32_sns_email_alerta_falha.png) |
| 33 | **AWS Budgets (Visão Geral)** | `My Monthly Cost Budget` (`US$ 20,00`, usado `US$ 0,50`, previsto `US$ 2,22`, `Íntegro`) | [Ver captura](docs/assets/33_aws_budgets_visao_geral.png) |
| 34 | **AWS Budgets (Alertas)** | Limites de alerta (`85%` real / `100%` previsto / `100%` real) não excedidos | [Ver captura](docs/assets/34_aws_budgets_alertas.png) |

---

## Estrutura do Repositório

```text
aws-stepfunctions-cpgf-auditoria/
├── .gitignore
├── README.md
├── data/
│   ├── raw/                     # CSVs brutos e teste_falha_schema.csv (ignorados no Git)
│   └── processed/               # Resultados CSV exportados do Amazon Athena
├── docs/
│   ├── dossie_executivo_mba_cpgf.md
│   ├── roteiro_captura_evidencias.md
│   └── assets/                  # Capturas de tela do Console AWS e alertas SNS (01..34)
├── infra/
│   ├── cpgf_auditoria_pipeline.asl.json
│   ├── eventbridge_s3_incoming_trigger.json
│   ├── iam_eventbridge_startsfn_role.json
│   ├── iam_lambda_cpgf_role.json
│   └── iam_stepfunctions_cpgf_role.json
├── sql/
│   ├── 00_ddl_cpgf_govspend.sql
│   ├── 01_auditoria_integridade_sigilo_favorecidos.sql
│   ├── 02_distribuicao_percentis_modalidade.sql
│   ├── 03_sensibilidade_regras_preliminares.sql
│   ├── 04_perfil_gastos_dispersao_ug.sql
│   └── 05_homogeneidade_intra_ug.sql
└── src/
    ├── cpgf_agregar.py
    └── cpgf_normalizar.py
```

---

## Como Reproduzir

1. **Provisionar Armazenamento e Controle (`us-east-1`):** crie o bucket `govspend-cpgf-datalake-9451` com prefixos `01-raw/incoming/`, `01-raw/historical/`, `02-trusted/`, `03-refined/`, `04-quarantine/` (ativando notificações do Amazon EventBridge) e crie a tabela DynamoDB `cpgf-ug-controle` com chave de partição `codigo_ug` (`String`, `1 RCU / 1 WCU`).
2. **Configurar IAM e Mensageria:** crie o tópico SNS `cpgf-compliance-alerts` com assinatura de e-mail confirmada e os papéis IAM aplicando as políticas da pasta [`infra/`](infra/).
3. **Implantar Funções Lambda:** crie `cpgf-normalizar` ([`src/cpgf_normalizar.py`](src/cpgf_normalizar.py), 256 MB, 2 min, `BUCKET_NAME` e `DYNAMODB_TABLE`) e `cpgf-agregar` ([`src/cpgf_agregar.py`](src/cpgf_agregar.py), 256 MB, 1 min, `BUCKET_NAME`).
4. **Criar Máquina de Estados e Gatilho:** implante `cpgf-auditoria-pipeline` no AWS Step Functions (tipo `Standard`, log nível `ALL` com dados de execução) usando [`infra/cpgf_auditoria_pipeline.asl.json`](infra/cpgf_auditoria_pipeline.asl.json), e crie a regra EventBridge `cpgf-s3-incoming-trigger` com [`infra/eventbridge_s3_incoming_trigger.json`](infra/eventbridge_s3_incoming_trigger.json).
5. **Ingerir Extratos e Consultar no Athena:** envie os arquivos CSV mensais do CPGF para `s3://govspend-cpgf-datalake-9451/01-raw/incoming/` em lotes pequenos (3–4 arquivos por vez devido ao limite de `1 WCU` no autocadastro) e execute os scripts da pasta [`sql/`](sql/) no Amazon Athena.
