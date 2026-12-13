CREATE DATABASE IF NOT EXISTS cpgf_govspend;

CREATE EXTERNAL TABLE IF NOT EXISTS cpgf_govspend.trusted_transacoes (
  codigo_orgao_superior string,
  nome_orgao_superior string,
  codigo_orgao string,
  nome_orgao string,
  codigo_ug string,
  nome_ug string,
  ano_extrato string,
  mes_extrato string,
  cpf_portador string,
  nome_portador string,
  documento_favorecido string,
  nome_favorecido string,
  categoria_favorecido string,
  tipo_transacao string,
  data_transacao string,
  valor_transacao double,
  flag_sigiloso boolean,
  flag_anomalia boolean,
  motivos_auditoria array<string>,
  arquivo_origem string,
  processado_em string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES ('ignore.malformed.json' = 'TRUE')
STORED AS TEXTFILE
LOCATION 's3://govspend-cpgf-datalake-9451/02-trusted/';
