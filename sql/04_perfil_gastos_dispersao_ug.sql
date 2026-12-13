SELECT
  codigo_ug,
  nome_ug,
  nome_orgao_superior,
  COUNT(*) AS qtd_transacoes,
  ROUND(SUM(valor_transacao), 2) AS volume_total_brl,
  ROUND(AVG(valor_transacao), 2) AS ticket_medio,
  ROUND(approx_percentile(valor_transacao, 0.50), 2) AS p50_mediana,
  ROUND(approx_percentile(valor_transacao, 0.90), 2) AS p90,
  ROUND(approx_percentile(valor_transacao, 0.95), 2) AS p95,
  ROUND(MAX(valor_transacao), 2) AS maximo,
  ROUND(stddev_samp(valor_transacao) / NULLIF(AVG(valor_transacao), 0), 2) AS coef_variacao
FROM cpgf_govspend.trusted_transacoes
WHERE valor_transacao > 0
GROUP BY 1, 2, 3
ORDER BY volume_total_brl DESC
LIMIT 25;
