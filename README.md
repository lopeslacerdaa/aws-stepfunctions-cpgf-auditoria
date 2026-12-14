# CPGF GovSpend - Auditoria Serverless na AWS

![AWS Step Functions](https://img.shields.io/badge/AWS-Step%20Functions-E7157B?style=flat-square&logo=amazonwebservices&logoColor=white)
![AWS Lambda](https://img.shields.io/badge/AWS-Lambda-FF9900?style=flat-square&logo=awslambda&logoColor=white)
![Amazon S3](https://img.shields.io/badge/Amazon-S3-569A31?style=flat-square&logo=amazons3&logoColor=white)
![Amazon DynamoDB](https://img.shields.io/badge/Amazon-DynamoDB-4053D6?style=flat-square&logo=amazondynamodb&logoColor=white)
![Amazon Athena](https://img.shields.io/badge/Amazon-Athena-8C4FFF?style=flat-square&logo=amazonwebservices&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)

Pipeline **100% serverless e orientado a eventos** na AWS (`us-east-1`) que ingere, normaliza, audita e gera alertas mensais sobre os gastos do **Cartão de Pagamento do Governo Federal (CPGF)**. Os dados públicos vêm do [Portal da Transparência - CPGF](https://portaldatransparencia.gov.br/download-de-dados/cpgf), cobrindo 12 competências (`2025/11` a `2026/10`).

A ideia aqui foi tirar a lógica de controle, retry e mensageria de dentro de scripts Python e colocar tudo de forma explícita no **AWS Step Functions**, com custo praticamente nulo em ociosidade e regras calibradas em cima dos dados reais no Amazon Athena.

| Volume auditado | Período | Anomalias sinalizadas | Duração ponta a ponta | Custo MTD (dez/2026) |
| :---: | :---: | :---: | :---: | :---: |
| **175.550 tx** (`R$ 136,39 mi`) | 12 meses (`11/2025` a `10/2026`) | **3.559** (`2,03%`) | `8,3s` a `30,7s` (falha: `0,53s`) | **US$ 0,60** de `US$ 20,00` |

---

## O problema que quis resolver

Quem já auditou despesa de cartão corporativo ou suprimento de fundos costuma esbarrar nos mesmos três pontos:

- **Revisão tardia e manual:** cada extrato chega em CSV com codificação legada (`latin-1`) e moeda no padrão brasileiro (`1.234,56`), exigindo limpeza antes de qualquer análise.
- **Ruído de regras arbitrárias:** limites chutados no olho enchem o time de falsos positivos. Na base inicial (`2025/11`), regras simples geraram **187 alertas falsos** em compras internacionais (por causa do código `-1` de estabelecimentos fora do país) e **646 alertas** de baixo valor em compras nacionais.
- **Orquestração escondida no código:** colocar retentativa, fallback e envio de e-mail dentro de uma única função dificulta auditar o fluxo, isolar arquivos ruins e ajustar tetos por Unidade Gestora (UG).

---

## Arquitetura

```mermaid
flowchart LR
    S3Raw["Amazon S3<br/>01-raw/incoming/*.csv"] -->|Object Created| EB["Amazon EventBridge<br/>cpgf-s3-incoming-trigger"]
    EB -->|StartExecution| SFN["AWS Step Functions (Standard)<br/>cpgf-auditoria-pipeline"]

    subgraph Orquestracao ["Maquina de Estados (cpgf-auditoria-pipeline)"]
        Norm["ValidarNormalizarCPGF<br/>(Lambda cpgf-normalizar)"] --> Aggr["AgregarRefinedCPGF<br/>(Lambda cpgf-agregar)"]
        Aggr --> Choice{"AvaliarAnomalias<br/>$.total_anomalias > 0"}
        Choice -->|Sim| SNSOk["NotificarAnomaliasSNS<br/>(Amazon SNS + KMS)"] --> EndOk["ConcluidoComAlertas"]
        Choice -->|Nao| EndClean["ConcluidoSemAnomalias"]
        Norm -->|Catch States.ALL| SNSFail["NotificarFalhaSNS<br/>(Amazon SNS + KMS)"] --> EndFail["EncerrarComFalha"]
        Aggr -->|Catch States.ALL| SNSFail
    end

    SFN --> Norm
    Norm <--> DDB[("Amazon DynamoDB<br/>cpgf-ug-controle")]
    Norm --> S3Trusted["S3 02-trusted/<br/>NDJSON .json.gz"]
    Norm --> S3Hist["S3 01-raw/historical/<br/>Lifecycle 7d"]
    Norm --> S3Quar["S3 04-quarantine/"]
    Aggr --> S3Ref["S3 03-refined/<br/>resumo_ug & anomalias_detalhe"]
    SFN -->|Logs ALL (retencao 2 sem)| CW["CloudWatch Logs<br/>/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs"]
    S3Trusted --> Athena["Amazon Athena<br/>Banco cpgf_govspend"]
```

![Grafo de execução bem-sucedida no AWS Step Functions](docs/assets/11_sfn_inspetor_grafo_sucesso.png)

![Grafo de desvio de falha e quarentena no AWS Step Functions](docs/assets/12_sfn_inspetor_grafo_falha.png)

### Recursos implantados (`us-east-1`)

| Camada (`Layer`) | Serviço AWS | Recurso | Papel no pipeline |
| :--- | :--- | :--- | :--- |
| `storage` | Amazon S3 | `govspend-cpgf-datalake-9451` | Camadas `01-raw/`, `02-trusted/`, `03-refined/` e `04-quarantine/`, eventos EventBridge ativos e lifecycle `expiration-staging-7d` em `01-raw/historical/` |
| `trigger` | Amazon EventBridge | `cpgf-s3-incoming-trigger` | Regra no barramento `default` filtrando `Object Created` em `01-raw/incoming/*.csv` ([JSON](infra/eventbridge_s3_incoming_trigger.json)) |
| `orchestration` | AWS Step Functions | `cpgf-auditoria-pipeline` | Máquina `Standard` com `Retry` exponencial (`MaxAttempts: 2`), `Catch` global, `Choice` e envio nativo ao SNS ([ASL](infra/cpgf_auditoria_pipeline.asl.json)) |
| `compute` | AWS Lambda | `cpgf-normalizar` (256 MB, 2 min) | Valida esquema, trata encoding e moeda, consulta/autocadastra UGs no DynamoDB, aplica as 4 regras, grava `.json.gz` particionado, isola falhas e arquiva o CSV ([código](src/cpgf_normalizar.py)) |
| `refinement` | AWS Lambda | `cpgf-agregar` (256 MB, 1 min) | Consolida KPIs por UG, detalha anomalias em `03-refined/` e monta o boletim executivo para o SNS ([código](src/cpgf_agregar.py)) |
| `control` | Amazon DynamoDB | `cpgf-ug-controle` (`1 RCU / 1 WCU`) | Chave `codigo_ug` (String) com `status_auditoria`, `limite_saque=1000`, `limite_transacao=4800` e `origem_cadastro=AUTO_INGESTAO` |
| `observability` | SNS & CloudWatch | `cpgf-compliance-alerts` e `-Logs` | Tópico SNS criptografado com KMS (`alias/aws/sns`); logs `ALL` no CloudWatch com retenção de `2 semanas` (`80,31 KB`) |
| `security` | AWS IAM | Roles dedicadas por serviço | Privilégio mínimo para Lambda, Step Functions e EventBridge ([`infra/`](infra/)) |

---

## Decisões técnicas e trade-offs

- **Lambda no lugar de Glue ou EC2/ECS:** um lote mensal tem entre `2,6 mil` e `21,9 mil` linhas e o pipeline fica ocioso mais de 99% do mês. Subir cluster Spark no Glue traz *cold start* de 1 a 3 minutos e custo por DPU-hora fora do Free Tier; no Lambda, o fluxo inteiro fecha entre `8,3s` e `30,7s` com custo zero parado. Quebrei em duas funções (`cpgf-normalizar` e `cpgf-agregar`) para que um problema ao formatar o boletim não impeça salvar a camada `02-trusted/`.
- **Step Functions Standard em vez de Express:** fluxo de auditoria pede execução *exactly-once*, histórico visual de entrada/saída por estado e possibilidade de *Redrive* se algo quebrar no meio.
- **Filtro antiloop no EventBridge + `Choice` anti-fadiga:** a regra escuta só `01-raw/incoming/*.csv`. Quando a Lambda grava em `01-raw/historical/`, `02-trusted/`, `03-refined/` ou `04-quarantine/`, o evento é ignorado e não dispara loop infinito. O estado `AvaliarAnomalias` só publica e-mail se `total_anomalias > 0`.
- **Retry enxuto e quarentena real:** `Retry` com backoff exponencial (`2s`, `MaxAttempts: 2`, `BackoffRate: 2`) cobre falhas transitórias sem multiplicar custo. Erro de esquema cai no `Catch` global (`States.ALL`), copia o arquivo para `04-quarantine/`, envia alerta técnico pelo SNS e fecha em `EncerrarComFalha`. No teste com `teste_falha_schema.csv`, tudo aconteceu em `0,526s`.
- **Cache em memória no DynamoDB:** a `cpgf-normalizar` guarda `cache_ugs` durante a execução para não gastar leitura repetida quando a mesma UG aparece centenas de vezes, mantendo a tabela em `1 RCU / 1 WCU`. Também deixei um fallback no código para registros iniciais gravados com `limite_transacao = 5000`.
- **Segurança, ciclo de vida e FinOps:** políticas IAM com ARN explícito (`s3:DeleteObject` restrito a `01-raw/incoming/*`), criptografia KMS no SNS (`alias/aws/sns`), expiração automática em 7 dias para os CSVs já arquivados em `01-raw/historical/`, retenção de `2 semanas` no log group do Step Functions e orçamento `My Monthly Cost Budget` (`US$ 20,00`). As tags de alocação de custos (`Project`, `Env`, `Layer`, `Owner`) foram ativadas no Billing em `14/12/2026`, então o gasto atual de `US$ 0,60` (previsão `US$ 2,13`) ainda não traz rateio retroativo por tag.

---

## Calibração no Athena e resultados dos 12 meses

Em vez de chutar limites fixos, usei **novembro/2025** (`16.941` transações, `R$ 12.577.197,37`) no Amazon Athena para levantar percentis por modalidade e testar o comportamento das regras preliminares. O diagnóstico de sensibilidade ([SQL 03](sql/03_sensibilidade_regras_preliminares.sql)) mostrou dois ruídos claros na regra inicial de favorecido sem identificação (`documento = -1`):

1. **187 falsos positivos em compras internacionais** (`COMPRA A/V - INT$ - APRES`, mediana de `R$ 29,64`), porque estabelecimentos fora do Brasil não têm CPF/CNPJ.
2. **646 alertas de baixo valor em compras nacionais** (mediana de `R$ 472,33`).

Por isso, compras internacionais saíram dessa checagem e a regra `FAVORECIDO_NAO_IDENTIFICADO_RELEVANTE` passou a valer apenas para **compras nacionais não sigilosas acima de `R$ 1.450,00`**, alinhado à mediana do `P95` intra-UG (`R$ 1.447,39`, [SQL 05](sql/05_homogeneidade_intra_ug.sql)).

| Modalidade (`2025/11`) | Qtd | `P50` | `P90` | `P95` | `P99` | Corte aplicado |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| Compra nacional (`COMPRA A/V - R$ - APRES`) | 11.793 | R$ 273,85 | R$ 1.422,98 | R$ 2.121,95 | R$ 4.767,44 | `> R$ 4.800,00` (ou teto da UG) |
| Despesa sigilosa | 3.650 | R$ 1.000,00 | R$ 1.000,00 | R$ 1.035,58 | R$ 8.708,34 | `> R$ 8.700,00` |
| Saque nacional (`SAQUE CASH/ATM BB`) | 1.265 | R$ 684,66 | R$ 1.000,00 | R$ 1.000,00 | R$ 1.000,00 | `> R$ 1.000,00` (ou teto da UG) |
| Saque internacional (`SAQUE - INT$ - APRES`) | 46 | R$ 1.250,73 | R$ 4.340,72 | R$ 4.651,98 | R$ 4.740,59 | `> R$ 4.350,00` |

Com os 12 meses ingeridos (`2025/11` a `2026/10`), a consulta consolidada ([SQL 01](sql/01_auditoria_integridade_sigilo_favorecidos.sql) | [CSV](data/processed/01%20-%20Auditoria%20de%20Integridade%2C%20Sigilo%20e%20Classifica%C3%A7%C3%A3o%20de%20Favorecidos.csv)) varreu apenas **4,92 MB** em **810 ms**, somando **175.550 transações**, **R$ 136.385.087,51**, **1.269 UGs distintas** e **3.559 anomalias (`2,03%`)**.

| Categoria de favorecido | Sigiloso | Transações | Volume total (R$) | Menor valor (R$) | Maior valor (R$) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `CNPJ` | Não | 100.835 | 59.213.187,86 | 0,03 | 52.343,80 |
| `SIGILOSO` | Sim | 45.918 | 53.300.871,19 | 2,00 | 187.046,80 |
| `SAQUE_ATM` | Não | 14.164 | 9.743.622,39 | 2,00 | 20.000,00 |
| `SEM_INFORMACAO` | Não | 8.829 | 9.029.303,08 | 0,17 | 98.564,82 |
| `CPF_MASCARADO` | Não | 5.804 | 5.098.102,99 | 0,07 | 29.000,00 |
| **Total (12 meses)** | - | **175.550** | **136.385.087,51** | - | - |

Das 339 UGs avaliadas em `2025/11` (`>= 10` transações), 149 (`43,95%`) operam com baixa dispersão (`CV <= 1,0`) e 190 (`56,05%`) com perfil mais heterogêneo - como órgãos centrais da Presidência e do Ministério da Justiça. Manter os tetos por UG no DynamoDB permite ajustar esses casos sem mexer em código.

---

## Destaques visuais

![Métricas de monitoramento do Step Functions (3 dias)](docs/assets/38_sfn_monitoramento_3d.jpg)

![Consulta consolidada dos 12 meses no Amazon Athena](docs/assets/15_athena_consulta_consolidada.png)

![Controle dinâmico por UG no Amazon DynamoDB](docs/assets/14_dynamodb_ug_controle.png)

![Boletins mensais e alerta de falha via Amazon SNS](docs/assets/30_sns_caixa_entrada_12_meses.jpg)

![Painel AWS Budgets atualizado (US$ 0,60 de US$ 20,00)](docs/assets/35_aws_budgets_060.png)

<details>
<summary><strong>Ver todas as 41 evidências do Console AWS (01 a 40 + Tags)</strong></summary>

A tabela completa com detalhamento mês a mês também está em [`docs/evidencias.md`](docs/evidencias.md).

| # | Recurso | Descrição | Captura |
| :---: | :--- | :--- | :---: |
| 01 | S3 | Raiz do bucket (`01-raw/`, `02-trusted/`, `03-refined/`, `04-quarantine/`) | [ver](docs/assets/01_s3_bucket_camadas.png) |
| 02 | S3 | Notificações EventBridge ativadas | [ver](docs/assets/02_s3_eventbridge_ativado.png) |
| 03 | S3 | 12 CSVs arquivados em `01-raw/historical/` | [ver](docs/assets/03_s3_raw_historical_completo.png) |
| 04 | S3 | Partições anuais em `02-trusted/` | [ver](docs/assets/04_s3_trusted_anos.png) |
| 05 | S3 | Partições mensais `2026/01` a `2026/10` em `02-trusted/` | [ver](docs/assets/05_s3_trusted_2026_meses.png) |
| 06 | S3 | Prefixos `anomalias_detalhe/` e `resumo_ug/` em `03-refined/` | [ver](docs/assets/06_s3_refined_particoes.png) |
| 07 | S3 | Arquivo `resumo_ug_202512.json` gerado | [ver](docs/assets/07_s3_refined_resumo_ug_202512.png) |
| 08 | EventBridge | Padrão JSON filtrando `01-raw/incoming/*.csv` | [ver](docs/assets/08_eventbridge_padrao_eventos.png) |
| 09 | EventBridge | Destino apontando para `cpgf-auditoria-pipeline` | [ver](docs/assets/09_eventbridge_destino_sfn.png) |
| 10 | Step Functions | Lista das 12 execuções (11 com êxito + 1 falha) | [ver](docs/assets/10_sfn_execucoes_lista.png) |
| 11 | Step Functions | Grafo de execução concluindo em `ConcluidoComAlertas` | [ver](docs/assets/11_sfn_inspetor_grafo_sucesso.png) |
| 12 | Step Functions | Grafo de falha desviando pelo `Catch #1` | [ver](docs/assets/12_sfn_inspetor_grafo_falha.png) |
| 13 | S3 | `teste_falha_schema.csv` isolado em `04-quarantine/` | [ver](docs/assets/13_s3_quarantine_teste_falha.png) |
| 14 | DynamoDB | Itens autocadastrados em `cpgf-ug-controle` | [ver](docs/assets/14_dynamodb_ug_controle.png) |
| 15 | Athena | Consulta 01 consolidada (`4,92 MB`, `810 ms`) | [ver](docs/assets/15_athena_consulta_consolidada.png) |
| 16 | Athena | Totais gerais (`175.550` tx, `R$ 136,39 mi`, `1.269` UGs) | [ver](docs/assets/16_athena_totais_gerais.png) |
| 17 | IAM | Lista de roles dedicadas | [ver](docs/assets/17_iam_roles_lista.png) |
| 18 | IAM | `Lambda-CPGF-Role` | [ver](docs/assets/18_iam_role_lambda.png) |
| 19 | IAM | Políticas inline de `Lambda-CPGF-Role` | [ver](docs/assets/19_iam_role_lambda_politicas.png) |
| 20 | IAM | `StepFunctions-CPGF-Role` | [ver](docs/assets/20_iam_role_stepfunctions.png) |
| 21 | IAM | Política `CPGF-StepFunctions-Policy` | [ver](docs/assets/21_iam_role_stepfunctions_politica.png) |
| 22 | IAM | `EventBridge-StartSFN-Role` | [ver](docs/assets/22_iam_role_eventbridge.png) |
| 23 | IAM | Role ativa vinculada à regra do EventBridge | [ver](docs/assets/23_iam_role_eventbridge_ativa.png) |
| 24 | CloudWatch | Timeline de eventos (sucesso) | [ver](docs/assets/24_cloudwatch_logs_sucesso_tabela.png) |
| 25 | CloudWatch | Eventos `ExecutionStarted` e `TaskStateEntered` | [ver](docs/assets/25_cloudwatch_logs_sucesso_inicio.png) |
| 26 | CloudWatch | Eventos `SucceedStateExited` e `ExecutionSucceeded` | [ver](docs/assets/26_cloudwatch_logs_sucesso_fim.png) |
| 27 | CloudWatch | Eventos `TaskFailed` com `ValueError` | [ver](docs/assets/27_cloudwatch_logs_falha_erro.png) |
| 28 | CloudWatch | Publicação SNS (`200`) e `ExecutionFailed` | [ver](docs/assets/28_cloudwatch_logs_falha_sns.png) |
| 29 | SNS | Tópico `cpgf-compliance-alerts` e assinatura confirmada | [ver](docs/assets/29_sns_topico_assinatura.png) |
| 30 | SNS | Caixa de entrada com os 12 boletins + alerta de falha | [ver](docs/assets/30_sns_caixa_entrada_12_meses.jpg) |
| 31 | SNS | Boletim executivo `10/2026` (`379` anomalias) | [ver](docs/assets/31_sns_email_boletim_202610.jpg) |
| 32 | SNS | Alerta técnico de falha de esquema | [ver](docs/assets/32_sns_email_alerta_falha.png) |
| 33 | Budgets | Visão geral inicial do orçamento (`US$ 0,50`) | [ver](docs/assets/33_aws_budgets_visao_geral.png) |
| 34 | Budgets | Regras de alerta (`85%` real / `100%` previsto / `100%` real) | [ver](docs/assets/34_aws_budgets_alertas.png) |
| 35 | Budgets | Visão geral atualizada (`US$ 0,60` de `US$ 20,00`, previsão `US$ 2,13`) | [ver](docs/assets/35_aws_budgets_060.png) |
| 36 | Billing | Cost summary MTD (`$0.60`), sem anomalias de custo | [ver](docs/assets/36_billing_resumo_custos.jpg) |
| 37 | S3 Lifecycle | Regra `expiration-staging-7d` ativa em `01-raw/historical/` | [ver](docs/assets/37_s3_lifecycle_expiration_7d.png) |
| 38 | Step Functions | Monitoramento `3d` (`11` sucessos, `1` falha, `0` timeouts/throttling) | [ver](docs/assets/38_sfn_monitoramento_3d.jpg) |
| 39 | SNS | Criptografia KMS configurada (`alias/aws/sns`) | [ver](docs/assets/39_sns_criptografia_kms.png) |
| 40 | CloudWatch | Retenção de `2 semanas` no grupo `-Logs` (`80,31 KB`) | [ver](docs/assets/40_cloudwatch_retencao_2sem.jpg) |
| 41 | Billing Tags | Tags de alocação de custos ativadas (`Env`, `Layer`, `Owner`, `Project`, `aws:createdBy`) | [ver](docs/assets/Tags.png) |

</details>

---

## O que eu evoluiria para produção

Em um ambiente corporativo com mais volume e times usando o pipeline, os próximos ajustes naturais seriam:

- **Infraestrutura como código (Terraform ou AWS CDK)** para versionar e subir tudo em contas `dev`/`prod` sem configuração manual no Console.
- **Retenção e logs mais enxutos:** mudar o log do Step Functions de `ALL` para `ERROR` após homologação e definir expiração também nos grupos `/aws/lambda/cpgf-*` (que neste lab ficaram sem expiração).
- **Endurecimento de SNS:** registrar política de acesso explícita no tópico e avaliar chave KMS gerenciada pelo cliente (CMK) caso haja exigência regulatória.
- **DynamoDB On-Demand e camada Refined colunar:** trocar `1 RCU / 1 WCU` por On-Demand em cargas massivas simultâneas e gravar `03-refined/` em Parquet para consumo direto em ferramentas de BI.
- **Testes automatizados em CI:** cobrir parsing de CSV, regras de anomalia e fluxo de quarentena com `pytest` e `moto`.

---

## Estrutura do repositório

```text
aws-stepfunctions-cpgf-auditoria/
├── .gitignore
├── README.md
├── data/
│   ├── raw/                     # CSVs brutos ignorados no Git (.gitkeep)
│   └── processed/               # Resultados CSV exportados do Amazon Athena
├── docs/
│   ├── evidencias.md            # Detalhamento mensal e catálogo das 41 evidências
│   └── assets/                  # Capturas do Console AWS e alertas SNS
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

## Como reproduzir

1. **S3 e DynamoDB (`us-east-1`):** crie o bucket `govspend-cpgf-datalake-9451` com prefixos `01-raw/incoming/`, `01-raw/historical/`, `02-trusted/`, `03-refined/` e `04-quarantine/`, ative notificações do EventBridge e configure a regra de lifecycle de 7 dias em `01-raw/historical/`. Crie a tabela DynamoDB `cpgf-ug-controle` (`codigo_ug` como String, `1 RCU / 1 WCU`).
2. **SNS e IAM:** crie o tópico `cpgf-compliance-alerts` com criptografia KMS (`alias/aws/sns`) e assinatura de e-mail confirmada; crie as roles aplicando as políticas de [`infra/`](infra/).
3. **Lambdas:** suba `cpgf-normalizar` ([`src/cpgf_normalizar.py`](src/cpgf_normalizar.py), 256 MB, 2 min, `BUCKET_NAME` e `DYNAMODB_TABLE`) e `cpgf-agregar` ([`src/cpgf_agregar.py`](src/cpgf_agregar.py), 256 MB, 1 min, `BUCKET_NAME`).
4. **Step Functions e EventBridge:** implante `cpgf-auditoria-pipeline` (`Standard`, log `ALL` com retenção de 2 semanas) a partir de [`infra/cpgf_auditoria_pipeline.asl.json`](infra/cpgf_auditoria_pipeline.asl.json) e a regra `cpgf-s3-incoming-trigger` usando [`infra/eventbridge_s3_incoming_trigger.json`](infra/eventbridge_s3_incoming_trigger.json).
5. **Carga e consulta:** baixe os extratos mensais em [Portal da Transparência - CPGF](https://portaldatransparencia.gov.br/download-de-dados/cpgf), envie em pequenos lotes (3 a 4 CSVs por vez para respeitar `1 WCU`) em `01-raw/incoming/` e rode os scripts de [`sql/`](sql/) no Amazon Athena.

---

Projeto mantido por Thiago Lopes de Lacerda.
