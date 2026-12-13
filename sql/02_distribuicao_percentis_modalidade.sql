WITH metricas AS (
  SELECT
    tipo_transacao,
    COUNT(*) AS qtd,
    ROUND(MIN(valor_transacao), 2) AS minimo,
    ROUND(AVG(valor_transacao), 2) AS media,
    approx_percentile(valor_transacao, ARRAY[0.25, 0.50, 0.75, 0.90, 0.95, 0.99]) AS p,
    ROUND(MAX(valor_transacao), 2) AS maximo
  FROM cpgf_govspend.trusted_transacoes
  WHERE valor_transacao > 0
  GROUP BY tipo_transacao
)
SELECT
  tipo_transacao,
  qtd,
  minimo,
  ROUND(p[2], 2) AS p50_mediana,
  ROUND(p[3], 2) AS p75,
  ROUND(p[4], 2) AS p90,
  ROUND(p[5], 2) AS p95,
  ROUND(p[6], 2) AS p99,
  ROUND(p[3] + 1.5 * (p[3] - p[1]), 2) AS corte_tukey_q3_iqr,
  maximo
FROM metricas
ORDER BY qtd DESC;
