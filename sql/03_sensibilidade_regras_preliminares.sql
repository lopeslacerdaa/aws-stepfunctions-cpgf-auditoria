SELECT
  motivo,
  tipo_transacao,
  COUNT(*) AS qtd_alertas,
  ROUND(MIN(valor_transacao), 2) AS menor_valor_alerta,
  ROUND(approx_percentile(valor_transacao, 0.50), 2) AS mediana_alerta,
  ROUND(MAX(valor_transacao), 2) AS maior_valor_alerta
FROM cpgf_govspend.trusted_transacoes
CROSS JOIN UNNEST(motivos_auditoria) AS t(motivo)
GROUP BY 1, 2
ORDER BY qtd_alertas DESC;
