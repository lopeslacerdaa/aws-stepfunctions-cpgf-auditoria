WITH perfil_ug AS (
  SELECT
    codigo_ug,
    COUNT(*) AS qtd_tx,
    AVG(valor_transacao) AS media_ug,
    approx_percentile(valor_transacao, 0.50) AS p50_ug,
    approx_percentile(valor_transacao, 0.90) AS p90_ug,
    approx_percentile(valor_transacao, 0.95) AS p95_ug,
    stddev_samp(valor_transacao) / NULLIF(AVG(valor_transacao), 0) AS cv_ug
  FROM cpgf_govspend.trusted_transacoes
  WHERE valor_transacao > 0
  GROUP BY codigo_ug
  HAVING COUNT(*) >= 10
)
SELECT
  COUNT(*) AS total_ugs_avaliadas,
  SUM(CASE WHEN cv_ug <= 1.0 THEN 1 ELSE 0 END) AS ugs_baixa_dispersao_cv_ate_1,
  SUM(CASE WHEN cv_ug > 1.0 THEN 1 ELSE 0 END) AS ugs_alta_dispersao_cv_acima_1,
  ROUND(approx_percentile(p50_ug, 0.50), 2) AS mediana_das_medianas_ug,
  ROUND(approx_percentile(p90_ug, 0.50), 2) AS mediana_do_p90_ug,
  ROUND(approx_percentile(p95_ug, 0.50), 2) AS mediana_do_p95_ug,
  ROUND(approx_percentile(cv_ug, 0.50), 2) AS cv_mediano_intra_ug
FROM perfil_ug;
