# Detalhamento Analítico e Evidências

Complemento técnico do [`README.md`](../README.md) com a evolução mensal dos 12 extratos processados (`2025/11` a `2026/10`), o diagnóstico preliminar no Amazon Athena e o catálogo das 41 capturas em [`docs/assets/`](assets/).

## Evolução mensal auditada (12 meses)

Dados de transações e volume conferidos em [`data/processed/01 - Auditoria de Integridade, Sigilo e Classificação de Favorecidos.csv`](../data/processed/01%20-%20Auditoria%20de%20Integridade%2C%20Sigilo%20e%20Classifica%C3%A7%C3%A3o%20de%20Favorecidos.csv); contagem de anomalias registrada nos boletins entregues pelo Amazon SNS ([`30_sns_caixa_entrada_12_meses.jpg`](assets/30_sns_caixa_entrada_12_meses.jpg)).

| Competência | Transações | Volume total (R$) | Anomalias sinalizadas |
| :---: | :---: | :---: | :---: |
| `2025/11` | 16.941 | 12.577.197,37 | 997 |
| `2025/12` | 21.891 | 19.480.589,48 | 442 |
| `2026/01` | 10.263 | 8.615.720,45 | 154 |
| `2026/02` | 2.675 | 2.012.669,23 | 42 |
| `2026/03` | 7.729 | 5.502.436,42 | 107 |
| `2026/04` | 14.741 | 10.912.502,00 | 232 |
| `2026/05` | 13.437 | 9.953.495,18 | 168 |
| `2026/06` | 18.793 | 13.026.839,49 | 217 |
| `2026/07` | 15.025 | 10.714.030,92 | 204 |
| `2026/08` | 15.237 | 11.724.649,65 | 277 |
| `2026/09` | 19.095 | 15.430.462,55 | 340 |
| `2026/10` | 19.723 | 16.434.494,77 | 379 |
| **Total** | **175.550** | **136.385.087,51** | **3.559** |

## Diagnóstico de sensibilidade na base de calibração (`2025/11`)

Resultado direto da [Consulta 03](../sql/03_sensibilidade_regras_preliminares.sql) ([CSV](../data/processed/03%20-%20Diagn%C3%B3stico%20de%20Sensibilidade%20das%20Regras%20Preliminares.csv)) usado para reduzir falsos positivos antes da ingestão histórica completa:

| Motivo preliminar | Tipo de transação | Alertas | Menor (R$) | Mediana (R$) | Maior (R$) |
| :--- | :--- | :---: | :---: | :---: | :---: |
| `FAVORECIDO_NAO_IDENTIFICADO` | `COMPRA A/V - R$ - APRES` | 646 | 7,70 | 472,33 | 33.743,36 |
| `FAVORECIDO_NAO_IDENTIFICADO` | `COMPRA A/V - INT$ - APRES` | 187 | 0,17 | 29,64 | 51.129,32 |
| `TRANSACAO_ACIMA_LIMITE` | `COMPRA A/V - R$ - APRES` | 95 | 5.040,00 | 6.757,06 | 33.743,36 |
| `TRANSACAO_ACIMA_LIMITE` | `Informações protegidas por sigilo` | 46 | 5.263,86 | 27.656,35 | 80.506,10 |
| `SAQUE_ACIMA_LIMITE` | `SAQUE - INT$ - APRES` | 34 | 1.231,23 | 1.716,90 | 4.740,59 |
| `TRANSACAO_ACIMA_LIMITE` | `COMPRA A/V - INT$ - APRES` | 8 | 9.851,76 | 23.569,68 | 51.129,32 |

Na [Consulta 05](../sql/05_homogeneidade_intra_ug.sql) ([CSV](../data/processed/05%20-%20Consolida%C3%A7%C3%A3o%20de%20Homogeneidade%20Intra-UG.csv)), das 339 UGs com 10 ou mais transações em `2025/11`, 149 (`43,95%`) tiveram `CV <= 1,0` e 190 (`56,05%`) tiveram `CV > 1,0`, com mediana das medianas em `R$ 308,21`, mediana do `P90` em `R$ 1.010,17`, mediana do `P95` em `R$ 1.447,39` e `CV` mediano de `1,04`.

## Catálogo das 41 evidências (`docs/assets/`)

### Amazon S3 (camadas, particionamento e ciclo de vida)
- `01_s3_bucket_camadas.png` - Raiz de `govspend-cpgf-datalake-9451` (`01-raw/`, `02-trusted/`, `03-refined/`, `04-quarantine/`).
- `02_s3_eventbridge_ativado.png` - Notificações do Amazon EventBridge habilitadas no bucket.
- `03_s3_raw_historical_completo.png` - 12 CSVs mensais (`202511_CPGF.csv` a `202610_CPGF.csv`) em `01-raw/historical/`.
- `04_s3_trusted_anos.png` - Partições `ano_extrato=2025/` e `ano_extrato=2026/` em `02-trusted/`.
- `05_s3_trusted_2026_meses.png` - Partições `mes_extrato=01/` a `mes_extrato=10/` em `ano_extrato=2026/`.
- `06_s3_refined_particoes.png` - Prefixos `anomalias_detalhe/` e `resumo_ug/` em `03-refined/`.
- `07_s3_refined_resumo_ug_202512.png` - Artefato `resumo_ug_202512.json`.
- `13_s3_quarantine_teste_falha.png` - Objeto `teste_falha_schema.csv` isolado em `04-quarantine/`.
- `37_s3_lifecycle_expiration_7d.png` - Regra `expiration-staging-7d` habilitada com expiração em 7 dias para `01-raw/historical/`.

### Amazon EventBridge e AWS Step Functions
- `08_eventbridge_padrao_eventos.png` - Padrão JSON de `cpgf-s3-incoming-trigger` restrito a `01-raw/incoming/*.csv`.
- `09_eventbridge_destino_sfn.png` - Destino apontando para `cpgf-auditoria-pipeline`.
- `10_sfn_execucoes_lista.png` - Lista com 12 execuções (11 com êxito + 1 falha controlada).
- `11_sfn_inspetor_grafo_sucesso.png` - Grafo concluindo em `ConcluidoComAlertas`.
- `12_sfn_inspetor_grafo_falha.png` - Desvio pelo `Catch #1` para `NotificarFalhaSNS -> EncerrarComFalha` (`0,526s`).
- `38_sfn_monitoramento_3d.jpg` - Métricas de execução (`3d`): `11` sucessos, `1` falha, `0` timeouts, `0` throttling, duração até `30,7 s`.

### Amazon DynamoDB e Amazon Athena
- `14_dynamodb_ug_controle.png` - Itens autocadastrados em `cpgf-ug-controle` (`AUTO_INGESTAO`).
- `15_athena_consulta_consolidada.png` - Consulta 01 consolidada (`60` linhas, `4,92 MB` lidos em `810 ms`).
- `16_athena_totais_gerais.png` - Totais gerais (`175.550` tx, `R$ 136.385.087,51`, `1.269` UGs, `3.559` anomalias, `45.918` sigilosas).

### AWS IAM
- `17_iam_roles_lista.png` - Papéis dedicados da solução.
- `18_iam_role_lambda.png` - Resumo de `Lambda-CPGF-Role`.
- `19_iam_role_lambda_politicas.png` - Políticas inline de privilégio mínimo em `Lambda-CPGF-Role`.
- `20_iam_role_stepfunctions.png` - Resumo de `StepFunctions-CPGF-Role`.
- `21_iam_role_stepfunctions_politica.png` - Política `CPGF-StepFunctions-Policy`.
- `22_iam_role_eventbridge.png` - Política `CPGF-EventBridge-Policy` (`states:StartExecution`).
- `23_iam_role_eventbridge_ativa.png` - Role ativa vinculada à regra do EventBridge.

### CloudWatch Logs e Amazon SNS
- `24_cloudwatch_logs_sucesso_tabela.png` - Timeline de execução bem-sucedida em `/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs`.
- `25_cloudwatch_logs_sucesso_inicio.png` - Eventos `ExecutionStarted` e `TaskStateEntered`.
- `26_cloudwatch_logs_sucesso_fim.png` - Eventos `SucceedStateExited` e `ExecutionSucceeded`.
- `27_cloudwatch_logs_falha_erro.png` - Eventos `TaskFailed` e `TaskStateExited` com `ValueError`.
- `28_cloudwatch_logs_falha_sns.png` - Publicação SNS (`HttpStatusCode: 200`) e `ExecutionFailed`.
- `29_sns_topico_assinatura.png` - Tópico `cpgf-compliance-alerts` com assinatura confirmada.
- `30_sns_caixa_entrada_12_meses.jpg` - Caixa de entrada com os 12 boletins mensais + alerta de falha.
- `31_sns_email_boletim_202610.jpg` - Boletim executivo de `10/2026` (`379` anomalias e Top 5 UGs).
- `32_sns_email_alerta_falha.png` - Alerta técnico de falha crítica de esquema.
- `39_sns_criptografia_kms.png` - Criptografia KMS configurada no tópico (`alias/aws/sns`).
- `40_cloudwatch_retencao_2sem.jpg` - Retenção de `2 semanas` no grupo `/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs` (`80,31 KB`).

### AWS Budgets, Billing e Tags FinOps
- `33_aws_budgets_visao_geral.png` - Captura inicial do `My Monthly Cost Budget` (`US$ 0,50` de `US$ 20,00`).
- `34_aws_budgets_alertas.png` - Limites de alerta (`85%` real / `100%` previsto / `100%` real).
- `35_aws_budgets_060.png` - Captura atualizada do `My Monthly Cost Budget` (`US$ 0,60` / `3,00%`, previsto `US$ 2,13`, status `Íntegro`).
- `36_billing_resumo_custos.jpg` - Cost summary MTD (`$0.60`), status do orçamento `OK` e sem anomalias de custo.
- `Tags.png` - Tags de alocação de custos (`aws:createdBy`, `Env`, `Layer`, `Owner`, `Project`) ativadas em `14/12/2026` (sem rateio retroativo sobre o gasto atual).
