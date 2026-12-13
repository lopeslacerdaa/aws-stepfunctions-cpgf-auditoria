SELECT
  ano_extrato,
  mes_extrato,
  categoria_favorecido,
  flag_sigiloso,
  COUNT(*) AS qtd_transacoes,
  ROUND(SUM(valor_transacao), 2) AS volume_total_brl,
  ROUND(MIN(valor_transacao), 2) AS menor_valor,
  ROUND(MAX(valor_transacao), 2) AS maior_valor
FROM cpgf_govspend.trusted_transacoes
GROUP BY 1, 2, 3, 4
ORDER BY qtd_transacoes DESC;
