# Roteiro Operacional de Finalização na AWS e Captura de Evidências

**Status geral:** **100% Concluído** (`2026-12-13`) — todas as **34 evidências** ordenadas cronologicamente conforme a arquitetura e a narrativa do projeto.

---

## Etapa A — Execuções Operacionais na AWS (Concluídas)

1. ✅ **Inclusão de agosto/2026 (`202608`)** junto aos extratos de `202601` a `202610` em `data/raw/`.
2. ✅ **Carga Incremental em Lotes (`01-raw/incoming/`):**
   - Lote 1 (`202601`–`202603`), Lote 2 (`202604`–`202606`) e Lote 3 (`202607`–`202610`) executados integralmente com **11/11** execuções `Com êxito` no Step Functions e zero *throttling* no DynamoDB (`1 WCU`).
   - Todos os 12 CSVs arquivados em `01-raw/historical/` e todas as partições `2025/11`–`2026/10` gravadas em `02-trusted/` e `03-refined/`.
3. ✅ **Simulação Controlada de Falha de Esquema (`teste_falha_schema.csv`):**
   - Execução interrompida em `0,526s`, cópia confirmada em `04-quarantine/teste_falha_schema.csv`, desvio via `Catch #1` → `NotificarFalhaSNS` → `EncerrarComFalha`, logs `ExecutionFailed` gravados no CloudWatch e e-mail de alerta recebido via SNS.
4. ✅ **Consulta 01 Consolidada no Amazon Athena:**
   - Executada sobre os 12 meses (`60` linhas, `4,92 MB` verificados em `810 ms`), totalizando **175.550 transações**, **R$ 136.385.087,51**, **1.269 UGs**, **45.918 sigilosas** e **3.559 anomalias**.
   - CSV exportado (`c4a61053-5e49-4574-ba2b-a5934003321d.csv`) movido para [`data/processed/01 - Auditoria de Integridade, Sigilo e Classificação de Favorecidos.csv`](../data/processed/01%20-%20Auditoria%20de%20Integridade%2C%20Sigilo%20e%20Classifica%C3%A7%C3%A3o%20de%20Favorecidos.csv).

---

## Etapa B — Inventário Cronológico de Evidências (`docs/assets/`, `01` a `34`)

### 1. Amazon S3 (Camadas e Particionamento)
- `01_s3_bucket_camadas.png` — Raiz de `govspend-cpgf-datalake-9451`
- `02_s3_eventbridge_ativado.png` — Notificações EventBridge ativadas em `Propriedades`
- `03_s3_raw_historical_completo.png` — `01-raw/historical/` com todos os 12 CSVs (`202511` a `202610`)
- `04_s3_trusted_anos.png` — `02-trusted/` exibindo `ano_extrato=2025/` e `ano_extrato=2026/`
- `05_s3_trusted_2026_meses.png` — Partições `mes_extrato=01/` a `mes_extrato=10/` em `ano_extrato=2026/`
- `06_s3_refined_particoes.png` — `03-refined/` (`anomalias_detalhe/` e `resumo_ug/`)
- `07_s3_refined_resumo_ug_202512.png` — `resumo_ug_202512.json`

### 2. Amazon EventBridge (Gatilho Orientado a Eventos)
- `08_eventbridge_padrao_eventos.png` — Regra `cpgf-s3-incoming-trigger` (padrão JSON)
- `09_eventbridge_destino_sfn.png` — Destino da regra apontando para `cpgf-auditoria-pipeline`

### 3. AWS Step Functions & Quarentena (Orquestração e Resiliência)
- `10_sfn_execucoes_lista.png` — Lista completa com 12 execuções (`11` `Com êxito` + `1` `Com falha`)
- `11_sfn_inspetor_grafo_sucesso.png` — Inspetor de Gráfico verde (`ConcluidoComAlertas`)
- `12_sfn_inspetor_grafo_falha.png` — Inspetor de Gráfico de `teste_falha_schema.csv` (`Catch #1` → `NotificarFalhaSNS` → `EncerrarComFalha`)
- `13_s3_quarantine_teste_falha.png` — Objeto `teste_falha_schema.csv` isolado em `04-quarantine/`

### 4. Amazon DynamoDB (Controle Dinâmico por UG)
- `14_dynamodb_ug_controle.png` — Tabela `cpgf-ug-controle` (`AUTO_INGESTAO`)

### 5. Amazon Athena (Consolidação Analítica)
- `15_athena_consulta_consolidada.png` — Consulta 01 consolidada (`60` linhas, `4,92 MB`, `810 ms`)
- `16_athena_totais_gerais.png` — Totais gerais dos 12 meses (`175.550` tx / `R$ 136.385.087,51`)

### 6. AWS IAM (Segurança e Privilégio Mínimo)
- `17_iam_roles_lista.png` — Lista de funções IAM
- `18_iam_role_lambda.png` — `Lambda-CPGF-Role`
- `19_iam_role_lambda_politicas.png` — `CPGF-Lambda-DynamoDB-Policy` e políticas inline
- `20_iam_role_stepfunctions.png` — `StepFunctions-CPGF-Role`
- `21_iam_role_stepfunctions_politica.png` — `CPGF-StepFunctions-Policy`
- `22_iam_role_eventbridge.png` — `EventBridge-StartSFN-Role`
- `23_iam_role_eventbridge_ativa.png` — `Amazon_EventBridge_Invoke_Step_Functions_1063641269`

### 7. CloudWatch Logs & Amazon SNS (Observabilidade e Alertas)
- `24_cloudwatch_logs_sucesso_tabela.png` — Timeline de sucesso em `/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs`
- `25_cloudwatch_logs_sucesso_inicio.png` — `ExecutionStarted` e `TaskStateEntered`
- `26_cloudwatch_logs_sucesso_fim.png` — `SucceedStateExited` e `ExecutionSucceeded`
- `27_cloudwatch_logs_falha_erro.png` — Eventos `TaskFailed` e `TaskStateExited` (`ValueError`)
- `28_cloudwatch_logs_falha_sns.png` — Publicação SNS e `ExecutionFailed` no CloudWatch Logs
- `29_sns_topico_assinatura.png` — Tópico `cpgf-compliance-alerts` (`Confirmado`)
- `30_sns_caixa_entrada_12_meses.jpg` — Caixa de entrada completa com os 12 boletins + alerta de falha
- `31_sns_email_boletim_202610.jpg` — E-mail executivo `10/2026` (`379` anomalias e Top 5 UGs)
- `32_sns_email_alerta_falha.png` — E-mail técnico `[CPGF GovSpend] FALHA na execucao do pipeline`

### 8. AWS Budgets (FinOps)
- `33_aws_budgets_visao_geral.png` — `My Monthly Cost Budget` (`US$ 20,00` / `US$ 0,50`)
- `34_aws_budgets_alertas.png` — Regras de alerta do AWS Budgets
