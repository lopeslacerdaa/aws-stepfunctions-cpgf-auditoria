# Dossiê Executivo e Técnico — Solução Serverless de Auditoria Contínua de Despesas Corporativas (CPGF GovSpend)

> **Documento-base estruturado para entrega executiva (MBA)** — redigido sob perspectiva comercial de implantação, governança, mitigação de riscos e eficiência financeira (FinOps), com todas as evidências numeradas cronologicamente (`01` a `34`) e métricas consolidadas dos **12 meses (`2025/11` a `2026/10`)**.

---

## 1. Sumário Executivo e Proposta de Valor Comercial

Organizações públicas e corporativas que operam com cartões de pagamento e suprimento de fundos enfrentam uma vulnerabilidade estrutural: **a auditoria ocorre semanas ou meses após o gasto, por amostragem manual, com alta taxa de falsos positivos e baixa rastreabilidade sobre desvios de conduta**. No caso do Cartão de Pagamento do Governo Federal (CPGF), o desafio é ampliado por extratos mensais em codificação legada, concentração relevante de despesas sob sigilo legal e forte heterogeneidade operacional entre unidades gestoras.

Este projeto apresenta a implantação ponta a ponta da solução **CPGF GovSpend**, uma plataforma **100% serverless e orientada a eventos** na Amazon Web Services (`us-east-1`), orquestrada pelo **AWS Step Functions**. Em vez de manter servidores ociosos ou acoplar regras de controle dentro de scripts monolíticos, a solução transforma cada novo extrato depositado no Data Lake em um ciclo automático de:

1. **Validação de contrato de dados e isolamento de falhas** (quarentena automatizada antes de contaminar indicadores analíticos);
2. **Normalização e enriquecimento paramétrico por unidade** (com autocadastro de unidades inéditas e ajuste dinâmico de alçadas sem *deploy* de código);
3. **Detecção estatística de anomalias calibrada empiricamente** (reduzindo ruído operacional e direcionando o esforço humano para ocorrências de risco real);
4. **Agregação executiva e disparo proativo de alertas** (boletim gerencial para *compliance* e alerta técnico imediato em caso de erro de ingestão).

### Resultados Comerciais Mensuráveis (Série Histórica Completa: `11/2025` a `10/2026`)

- **Escala auditada ponta a ponta:** **175.550 transações** e **R$ 136.385.087,51** processados em **1.269 Unidades Gestoras distintas** ao longo de 12 competências mensais.
- **Precisão operacional e corte de ruído:** apenas **3.559 transações anômalas (2,03%)** foram sinalizadas para revisão humana — após a calibração no Amazon Athena eliminar **187 falsos alertas** em transações internacionais e **646 apontamentos** de baixo valor identificados nas regras preliminares.
- **Execução veloz e TCO mínimo:** lotes mensais executados entre **8,276s e 30,686s** sem ociosidade de infraestrutura e com custo mensal acompanhado na conta em **US$ 0,50** (`2,52%` do orçamento de `US$ 20,00`, previsão de `US$ 2,22`).
- **Resiliência validada em simulação real:** arquivo com esquema corrompido (`teste_falha_schema.csv`) foi interceptado e isolado em **0,526s** na camada de quarentena, com notificação técnica entregue por e-mail via SNS.

---

## 2. Caso de Negócio e Arquitetura da Solução

### 2.1 Por que Orquestração Explícita com AWS Step Functions

Em ambientes produtivos, o erro mais comum em pipelines de dados é embutir regras de retentativa, roteamento condicional, envio de e-mails e tratamento de exceções dentro de funções Lambda isoladas. Essa prática cria código rígido, difícil de auditar por times de risco e caro para depurar quando ocorrem falhas parciais.

A arquitetura implantada adota o **AWS Step Functions (Workflow Standard)** como camada explícita de orquestração:

- **Garantia *Exactly-Once* e Auditoria Visual:** workflows *Standard* preservam o grafo visual e os *payloads* de cada etapa, permitindo que gestores de tecnologia e auditores inspecionem exatamente qual regra foi disparada em cada competência.
- **Desacoplamento entre Orquestração, Computação e Mensageria:** a máquina de estados `cpgf-auditoria-pipeline` coordena as funções `cpgf-normalizar` (camada `compute`) e `cpgf-agregar` (camada `refinement`), decide condicionalmente pelo estado `Choice` (`AvaliarAnomalias`) — evitando fadiga de alertas ao encerrar silenciosamente em `ConcluidoSemAnomalias` quando não há desvios — e aciona o **Amazon SNS** de forma nativa (`arn:aws:states:::sns:publish`), sem código de e-mail dentro das Lambdas.
- **Resiliência Controlada:** políticas de `Retry` exponencial (`IntervalSeconds: 2`, `MaxAttempts: 2`, `BackoffRate: 2`) tratam instabilidades transitórias sem risco de multiplicação descontrolada de custos, enquanto blocos `Catch` (`States.ALL`) capturam falhas de schema ou execução e disparam alerta imediato pelo caminho `NotificarFalhaSNS -> EncerrarComFalha`.

### 2.2 Decisão de Computação: Por que AWS Lambda frente a EC2, ECS ou AWS Glue

Para a volumetria mensal do CPGF (entre 2,6 mil e 22 mil registros por extrato), a escolha do **AWS Lambda** frente a outras opções de computação na AWS apoia-se em três critérios arquiteturais e financeiros:

| Critério | Instâncias EC2 / Contêineres ECS | AWS Glue (Spark ETL) | AWS Lambda (Solução Adotada) |
| :--- | :--- | :--- | :--- |
| **Ociosidade e Custo Fixo** | Consumo contínuo 24/7 mesmo quando o pipeline fica ocioso > 99% do mês | Cobrança por DPU-hora fora do Free Tier para provisionamento de cluster | **Custo zero em ociosidade**, escala a partir de zero e cobrança por milissegundo no Free Tier |
| **Tempo de Inicialização e Execução** | Exige gestão de sistema, *autoscaling* ou serviço ativo | *Cold start* típico de 1 a 3 minutos apenas para subir executores Spark | Fluxos mensais completos concluídos entre **8,276s e 30,686s** (incluindo autocadastro no DynamoDB) |
| **Modularidade e Isolamento de Falhas** | Tendência a monolitos acoplados | Focado em ETL distribuído pesado | Separação limpa entre `cpgf-normalizar` e `cpgf-agregar`: falhas de formatação de boletim não comprometem a gravação da camada `02-trusted/` |

### 2.3 Fluxo Operacional Ponta a Ponta

1. **Ingestão Orientada a Eventos e Proteção Antiloop (`S3 -> EventBridge -> Step Functions`):** o depósito de qualquer extrato CSV no prefixo `01-raw/incoming/` do bucket `govspend-cpgf-datalake-9451` (com notificações EventBridge habilitadas) aciona a regra `cpgf-s3-incoming-trigger` no barramento `default`. O filtro curinga estrito (`01-raw/incoming/*.csv`) impede *loops* infinitos quando as funções gravam artefatos em `01-raw/historical/`, `02-trusted/`, `03-refined/` ou `04-quarantine/`.
2. **Camada de Normalização, Controle e Quarentena (`cpgf-normalizar` + DynamoDB):**
   - Valida colunas obrigatórias do CSV (`CÓDIGO UNIDADE GESTORA`, `ANO EXTRATO`, `MÊS EXTRATO`, `TRANSAÇÃO`, `VALOR TRANSAÇÃO`). Se o esquema for inválido, copia o arquivo para `04-quarantine/` e lança erro capturado pelo `Catch` do Step Functions.
   - Trata codificação (`latin-1`, `utf-8-sig`, `utf-8`) e converte moeda brasileira (`1.234,56`) via `Decimal`.
   - Consulta a tabela NoSQL `cpgf-ug-controle` no Amazon DynamoDB utilizando um dicionário de **cache em memória (`cache_ugs`)** durante a execução: se uma mesma UG aparece centenas de vezes no extrato, o banco é consultado apenas uma vez, preservando a capacidade provisionada de `1 RCU / 1 WCU`. Unidades inéditas são autocadastradas dinamicamente (`origem_cadastro = AUTO_INGESTAO`, `status_auditoria = ATIVA`, `limite_saque = 1000`, `limite_transacao = 4800`).
   - Grava registros conformes e enriquecidos na camada `02-trusted/ano_extrato=AAAA/mes_extrato=MM/` em NDJSON compactado (`.json.gz`), isola eventuais linhas malformadas em `04-quarantine/` e arquiva o CSV original em `01-raw/historical/`.
3. **Camada Analítica Executiva (`cpgf-agregar` -> `03-refined/`):**
   - Consolida métricas financeiras e de risco por Unidade Gestora (`03-refined/resumo_ug/`) e gera a trilha detalhada de anomalias (`03-refined/anomalias_detalhe/`).
   - Monta o ranking das **Top 5 Unidades Gestoras por volume gasto** e o resumo por motivo de alerta para publicação automática via SNS.
4. **Decisão e Notificação (`Choice` -> Amazon SNS):**
   - Se `total_anomalias > 0`, publica o boletim executivo no tópico `cpgf-compliance-alerts` e encerra em `ConcluidoComAlertas`; caso contrário, evita fadiga de alertas encerrando silenciosamente em `ConcluidoSemAnomalias`.

![Arquitetura de Camadas no Amazon S3](assets/01_s3_bucket_camadas.png)
*Figura 1 (`01_s3_bucket_camadas.png`) — Organização física do Data Lake `govspend-cpgf-datalake-9451` separando pouso e histórico (`01-raw/`), dados normalizados compactados (`02-trusted/`), agregações executivas (`03-refined/`) e quarentena (`04-quarantine/`).*

![Notificações EventBridge ativadas no S3](assets/02_s3_eventbridge_ativado.png)
*Figura 2 (`02_s3_eventbridge_ativado.png`) — Integração nativa do bucket `govspend-cpgf-datalake-9451` com o Amazon EventBridge ativada para disparo automático sem polling.*

![Histórico Completo Arquivado no S3](assets/03_s3_raw_historical_completo.png)
*Figura 3 (`03_s3_raw_historical_completo.png`) — Camada `01-raw/historical/` com todos os 12 extratos mensais (`202511_CPGF.csv` a `202610_CPGF.csv`) movidos automaticamente após o processamento.*

![Partições Anuais na Camada Trusted](assets/04_s3_trusted_anos.png)
*Figura 4 (`04_s3_trusted_anos.png`) — Particionamento anual na camada `02-trusted/` (`ano_extrato=2025/` e `ano_extrato=2026/`).*

![Partições Mensais da Camada Trusted 2026](assets/05_s3_trusted_2026_meses.png)
*Figura 5 (`05_s3_trusted_2026_meses.png`) — Particionamento mensal Hive (`mes_extrato=01/` a `mes_extrato=10/`) em `ano_extrato=2026/` no formato NDJSON compactado (`.json.gz`).*

![Camada Refined no S3](assets/06_s3_refined_particoes.png)
*Figura 6 (`06_s3_refined_particoes.png`) — Estrutura analítica da camada `03-refined/` (`anomalias_detalhe/` e `resumo_ug/`).*

![Artefato Gerado na Camada Refined](assets/07_s3_refined_resumo_ug_202512.png)
*Figura 7 (`07_s3_refined_resumo_ug_202512.png`) — Artefato `resumo_ug_202512.json` gerado automaticamente pela Lambda `cpgf-agregar`.*

![Regra EventBridge com padrão de eventos](assets/08_eventbridge_padrao_eventos.png)
*Figura 8 (`08_eventbridge_padrao_eventos.png`) — Regra `cpgf-s3-incoming-trigger` filtrando `Object Created` restrito a `01-raw/incoming/*.csv` (proteção antiloop).*

![Destino Step Functions no EventBridge](assets/09_eventbridge_destino_sfn.png)
*Figura 9 (`09_eventbridge_destino_sfn.png`) — Destino da regra EventBridge conectado diretamente à máquina de estados `cpgf-auditoria-pipeline`.*

![Lista Completa de Execuções no Step Functions](assets/10_sfn_execucoes_lista.png)
*Figura 10 (`10_sfn_execucoes_lista.png`) — Histórico completo com 12 execuções automatizadas no AWS Step Functions (`11` execuções mensais `Com êxito` entre `8,276s` e `30,686s` + `1` teste de falha controlada).*

![Inspetor de Gráfico — Execução Bem-Sucedida](assets/11_sfn_inspetor_grafo_sucesso.png)
*Figura 11 (`11_sfn_inspetor_grafo_sucesso.png`) — Inspetor de Gráfico de execução bem-sucedida percorrendo `ValidarNormalizarCPGF -> AgregarRefinedCPGF -> AvaliarAnomalias -> NotificarAnomaliasSNS -> ConcluidoComAlertas`.*

![Inspetor de Gráfico — Execução de Falha Controlada](assets/12_sfn_inspetor_grafo_falha.png)
*Figura 12 (`12_sfn_inspetor_grafo_falha.png`) — Simulação controlada (`teste_falha_schema.csv`) desviando pelo bloco `Catch #1` para `NotificarFalhaSNS -> EncerrarComFalha` em `0,526s`.*

![Isolamento de Falha em Quarentena no S3](assets/13_s3_quarantine_teste_falha.png)
*Figura 13 (`13_s3_quarantine_teste_falha.png`) — Objeto `teste_falha_schema.csv` (`30,0 B`) isolado na camada `04-quarantine/` sem contaminar a base analítica.*

---

## 3. Inteligência Analítica, Calibração Empírica e Resultado Consolidado

Em soluções comerciais de *compliance*, limiares escolhidos por intuição geram dois fracassos opostos: tetos baixos demais saturam a equipe de auditoria com falsos positivos; tetos altos demais deixam desvios relevantes passarem sem alerta. Para evitar esse viés, o motor de regras foi calibrado empiricamente no **Amazon Athena** (`cpgf_govspend.trusted_transacoes`) sobre a competência de referência **novembro/2025** (**16.941 transações** totalizando **R$ 12.577.197,37**).

### 3.1 Calibração Estatística de Limiares e Eliminação de Falsos Positivos (`2025/11`)

A análise de percentis por modalidade (`approx_percentile` no Athena) fundamentou quatro regras objetivas implementadas na função `cpgf-normalizar`:

| Modalidade Analisada | Qtd (`2025/11`) | Mediana (`P50`) | `P90` | `P95` | `P99` | Regra e Corte Calibrado |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| Compra Nacional (`COMPRA A/V - R$ - APRES`) | 11.793 | R$ 273,85 | R$ 1.422,98 | R$ 2.121,95 | R$ 4.767,44 | `COMPRA_NACIONAL_ACIMA_LIMITE`: **> R$ 4.800,00** (ou teto da UG no DynamoDB) |
| Despesa Sigilosa | 3.650 | R$ 1.000,00 | R$ 1.000,00 | R$ 1.035,58 | R$ 8.708,34 | `SIGILOSO_ACIMA_LIMITE`: **> R$ 8.700,00** |
| Saque Nacional (`SAQUE CASH/ATM BB`) | 1.265 | R$ 684,66 | R$ 1.000,00 | R$ 1.000,00 | R$ 1.000,00 | `SAQUE_ACIMA_LIMITE` (Nacional): **> R$ 1.000,00** (ou teto da UG) |
| Saque Internacional (`SAQUE - INT$ - APRES`) | 46 | R$ 1.250,73 | R$ 4.340,72 | R$ 4.651,98 | R$ 4.740,59 | `SAQUE_ACIMA_LIMITE` (Internacional): **> R$ 4.350,00** |

**Impacto do diagnóstico de sensibilidade (Consulta 03):**  
Na versão preliminar das regras, a sinalização genérica de favorecido `-1` gerou **187 alertas** em compras internacionais (`COMPRA A/V - INT$ - APRES`, com mediana de apenas `R$ 29,64`, pois estabelecimentos estrangeiros não possuem CNPJ/CPF) e **646 alertas** em compras nacionais (mediana de `R$ 472,33`). A regra foi refinada para `FAVORECIDO_NAO_IDENTIFICADO_RELEVANTE`, disparando **apenas para compras nacionais não sigilosas com documento `-1` acima de R$ 1.450,00** — corte ancorado na mediana do `P95` intra-UG (`R$ 1.447,39`).

### 3.2 Justificativa Executiva da Parametrização por UG no DynamoDB

A avaliação de dispersão interna das **339 Unidades Gestoras** com 10 ou mais transações (Consulta 05 em `2025/11`) revelou dois perfis organizacionais distintos:

- **149 UGs (43,95%) com baixa dispersão interna (`CV <= 1,0`):** comportamento altamente previsível, com mediana local de **R$ 308,21**, mediana do `P90` em **R$ 1.010,17** e mediana do `P95` em **R$ 1.447,39**. Exemplo claro são superintendências regionais da Polícia Federal e PRF (como UG `200386` no PA com `CV = 0,11`, UG `200258` PRF com `CV = 0,12` e UG `200350` em MG com `CV = 0,18`), cujo `P50`, `P90` e `P95` estabilizam exatamente em `R$ 1.000,00`.
- **190 UGs (56,05%) com alta dispersão interna (`CV > 1,0`):** órgãos centrais com missões especiais, logística complexa e gastos heterogêneos, como a **Presidência da República** (UG `110809`: `374` transações, **R$ 1.427.323,63**, `CV = 3,02`, pico de `R$ 80.506,10`) e o **Ministério da Justiça e Segurança Pública** (UG `200334`: `693` transações, **R$ 1.083.963,77**, `CV = 2,35`).

**Decisão de negócio resultante:** uma regra única para todo o governo é ineficaz. Armazenar os parâmetros por UG na tabela `cpgf-ug-controle` permite que a área de governança libere tetos específicos para órgãos centrais de alta variabilidade ou reduza alçadas (ou bloqueie via `status_auditoria != ATIVA`) de unidades regionais sem qualquer alteração de código ou parada operacional.

![Controle Paramétrico no Amazon DynamoDB](assets/14_dynamodb_ug_controle.png)
*Figura 14 (`14_dynamodb_ug_controle.png`) — Tabela `cpgf-ug-controle` no Amazon DynamoDB demonstrando o autocadastro dinâmico (`AUTO_INGESTAO`, `limite_saque=1000`, `limite_transacao=4800`/`5000`, `status_auditoria=ATIVA`).*

### 3.3 Consolidação Completa da Série Histórica (`11/2025` a `10/2026`) no Amazon Athena

Após o processamento integral dos 12 meses, a Consulta 01 consolidada no Amazon Athena varreu apenas **4,92 MB** em **810 ms**, cobrindo **175.550 transações**, **R$ 136.385.087,51** em volume financeiro, **1.269 Unidades Gestoras distintas** e **3.559 anomalias sinalizadas** (**2,03%** da base).

#### Distribuição por Categoria de Favorecido (12 meses)

| Categoria de Favorecido | Sigiloso | Transações | Volume Total (R$) | Participação no Volume | Menor Valor (R$) | Maior Valor (R$) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `CNPJ` (Fornecedor identificado) | Não | 100.835 | 59.213.187,86 | 43,42% | 0,03 | 52.343,80 |
| `SIGILOSO` (Despesa protegida) | Sim | 45.918 | 53.300.871,19 | 39,08% | 2,00 | 187.046,80 |
| `SAQUE_ATM` (Saque em espécie) | Não | 14.164 | 9.743.622,39 | 7,14% | 2,00 | 20.000,00 |
| `SEM_INFORMACAO` (Código `-1`) | Não | 8.829 | 9.029.303,08 | 6,62% | 0,17 | 98.564,82 |
| `CPF_MASCARADO` (Pessoa física) | Não | 5.804 | 5.098.102,99 | 3,74% | 0,07 | 29.000,00 |
| **Total Consolidado (12 meses)** | — | **175.550** | **136.385.087,51** | **100,00%** | — | — |

#### Evolução Mensal Auditada e Anomalias Detectadas

| Competência | Transações Auditadas | Volume Total (R$) | Anomalias Sinalizadas |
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
| **Total (12 meses)** | **175.550** | **136.385.087,51** | **3.559** |

![Consulta Consolidada no Amazon Athena](assets/15_athena_consulta_consolidada.png)
*Figura 15 (`15_athena_consulta_consolidada.png`) — Consulta 01 consolidada no Amazon Athena retornando 60 agrupamentos para os 12 meses (`2025/11`–`2026/10`) com apenas `4,92 MB` verificados em `810 ms`.*

![Totalizadores Gerais no Amazon Athena](assets/16_athena_totais_gerais.png)
*Figura 16 (`16_athena_totais_gerais.png`) — Totais gerais consolidados da série histórica: `175.550` transações, `R$ 136.385.087,51`, `1.269` UGs, `3.559` anomalias e `45.918` despesas sigilosas.*

---

## 4. Segurança, Observabilidade, FinOps e Roadmap de Implantação

### 4.1 Segurança e Privilégio Mínimo (AWS IAM)

Todo o acesso entre serviços utiliza papéis dedicados com escopo estrito de recursos (`Resource` explícito por ARN), eliminando credenciais estáticas e permissões amplas:
- **`Lambda-CPGF-Role`:** políticas inline restritas (`CPGF-Lambda-DynamoDB-Policy` para `GetItem`/`PutItem` na tabela `cpgf-ug-controle`; `CPGF-Lambda-Policy` com `s3:DeleteObject` restrito a `01-raw/incoming/*` e logs apenas em `/aws/lambda/cpgf-*:*`; `CPGF-Lambda-SNS-Policy` no tópico `cpgf-compliance-alerts`).
- **`StepFunctions-CPGF-Role`:** política `CPGF-StepFunctions-Policy` com invocação restrita a `function:cpgf-*`, leitura na `cpgf-ug-controle`, publicação no tópico SNS (com condição `kms:ViaService = sns.us-east-1.amazonaws.com`) e entrega de vended logs no CloudWatch.
- **`EventBridge-StartSFN-Role` / `Amazon_EventBridge_Invoke_Step_Functions_1063641269`:** permissão única de `states:StartExecution` exclusivamente sobre `cpgf-auditoria-pipeline`.

![Papéis IAM da Solução](assets/17_iam_roles_lista.png)
*Figura 17 (`17_iam_roles_lista.png`) — Papéis dedicados no AWS IAM garantindo isolamento de privilégio mínimo entre EventBridge, Step Functions e Lambda.*

![Políticas da Role Lambda](assets/19_iam_role_lambda_politicas.png)
*Figura 18 (`19_iam_role_lambda_politicas.png`) — Políticas inline de privilégio mínimo em `Lambda-CPGF-Role` (`CPGF-Lambda-DynamoDB-Policy`, `CPGF-Lambda-Policy`, `CPGF-Lambda-SNS-Policy`).*

![Política da Role Step Functions](assets/21_iam_role_stepfunctions_politica.png)
*Figura 19 (`21_iam_role_stepfunctions_politica.png`) — Política `CPGF-StepFunctions-Policy` restringindo invocação às Lambdas `cpgf-*`, leitura no DynamoDB e publicação no SNS.*

![Role Ativa do Gatilho EventBridge](assets/23_iam_role_eventbridge_ativa.png)
*Figura 20 (`23_iam_role_eventbridge_ativa.png`) — Permissão exclusiva `states:StartExecution` para a máquina `cpgf-auditoria-pipeline`.*

### 4.2 Observabilidade e Comunicação Executiva

- **Auditoria Técnica (CloudWatch Logs):** o grupo `/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs` registra integralmente os eventos de ciclo de vida tanto em execuções bem-sucedidas (`ExecutionStarted`, `TaskStateEntered`, `TaskSucceeded`, `SucceedStateExited`, `ExecutionSucceeded`) quanto na falha controlada (`TaskFailed` com `ValueError`, publicação SNS com `HttpStatusCode: 200`, `FailStateEntered` e `ExecutionFailed`).
- **Comunicação Desacoplada (Amazon SNS):** assinantes de negócios (`thiago.lacerda@al.infnet.edu.br`, assinatura confirmada no tópico `cpgf-compliance-alerts`) recebem boletins mensais com o resumo financeiro, distribuição de motivos de anomalia e ranking das Top 5 UGs; assinantes técnicos recebem alertas imediatos de falha de esquema ou erro de execução.

![Eventos de Sucesso no CloudWatch Logs](assets/24_cloudwatch_logs_sucesso_tabela.png)
*Figura 21 (`24_cloudwatch_logs_sucesso_tabela.png`) — Fluxo completo de eventos de estado registrado no CloudWatch Logs em execução bem-sucedida.*

![Eventos de Falha no CloudWatch Logs](assets/27_cloudwatch_logs_falha_erro.png)
*Figura 22 (`27_cloudwatch_logs_falha_erro.png`) — Registro da exceção `ValueError` em `/aws/vendedlogs/states/cpgf-auditoria-pipeline-Logs` durante o teste `teste_falha_schema.csv`.*

![Publicação SNS e ExecutionFailed no CloudWatch](assets/28_cloudwatch_logs_falha_sns.png)
*Figura 23 (`28_cloudwatch_logs_falha_sns.png`) — Evidência técnica de publicação no SNS (`HttpStatusCode: 200`) e encerramento controlado em `ExecutionFailed`.*

![Tópico SNS e Assinatura Confirmada](assets/29_sns_topico_assinatura.png)
*Figura 24 (`29_sns_topico_assinatura.png`) — Tópico `cpgf-compliance-alerts` no Amazon SNS com assinatura por e-mail confirmada.*

![Caixa de Entrada com Todos os Boletins SNS](assets/30_sns_caixa_entrada_12_meses.jpg)
*Figura 25 (`30_sns_caixa_entrada_12_meses.jpg`) — Caixa de entrada demonstrando a entrega automatizada dos 12 boletins mensais (`11/2025` a `10/2026`) e do alerta técnico de falha.*

![Boletim Executivo Recebido via Amazon SNS](assets/31_sns_email_boletim_202610.jpg)
*Figura 26 (`31_sns_email_boletim_202610.jpg`) — Boletim executivo de `10/2026` (`19.723` transações, `R$ 16.434.494,77`, `379` anomalias e Top 5 UGs).*

![Alerta Técnico de Falha via Amazon SNS](assets/32_sns_email_alerta_falha.png)
*Figura 27 (`32_sns_email_alerta_falha.png`) — Notificação técnica de falha crítica enviada pelo estado `NotificarFalhaSNS` após rejeição de esquema.*

### 4.3 Governança FinOps e Prontidão para Escala Comercial

- **Rastreabilidade de Custos por Tags e Orçamento:** todos os componentes seguem a taxonomia `Project=cpgf-govspend`, `Env=dev`, `Owner=Administrator` e `Layer=<camada>`, com controle preventivo no **AWS Budgets** (`My Monthly Cost Budget`: limite de **US$ 20,00**, gasto acumulado em dezembro/2026 de **US$ 0,50** / `2,52%`, previsão mensal de **US$ 2,22** e alertas configurados em `85%` real, `100%` previsto e `100%` real — todos em status `Não excedido`).
- **Otimização de Armazenamento e Leitura:** a camada `02-trusted/` é gravada em NDJSON compactado com `gzip` (`.json.gz`) e particionamento lógico `ano_extrato=AAAA/mes_extrato=MM/`, permitindo que consultas completas sobre 12 meses no Athena leiam apenas **4,92 MB**.
- **Recomendações para Implantação em Produção (Pós-Piloto):**
  1. **Logs por Exceção:** alterar o nível de logging do Step Functions de `ALL` para `ERROR` após a fase de homologação, evitando custos de ingestão e retenção de grandes volumes de *payloads* no CloudWatch Logs.
  2. **Capacidade de Escrita no DynamoDB:** em cargas históricas massivas com muitas UGs inéditas simultâneas, migrar temporariamente `cpgf-ug-controle` de `1 RCU / 1 WCU` para modo **On-Demand** (ou processar em pequenos lotes controlados, como adotado neste projeto) para evitar *throttling*.
  3. **Evolução da Camada Refined:** converter saídas de `03-refined/` para **Apache Parquet** com integração direta a painéis executivos no **Amazon QuickSight** e políticas de ciclo de vida S3 (*Standard-IA* / *Glacier*).

![Painel AWS Budgets — Visão Geral](assets/33_aws_budgets_visao_geral.png)
*Figura 28 (`33_aws_budgets_visao_geral.png`) — Orçamento `My Monthly Cost Budget` no AWS Budgets confirmando operação integral dentro do teto definido (`US$ 0,50` de `US$ 20,00`).*

![Alertas do AWS Budgets](assets/34_aws_budgets_alertas.png)
*Figura 29 (`34_aws_budgets_alertas.png`) — Regras de alerta de custo real e previsto no AWS Budgets sem violações.*
