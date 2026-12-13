import gzip
import json
import os
from collections import Counter, defaultdict
from datetime import datetime, timezone
import boto3

s3_client = boto3.client("s3")
BUCKET_NAME = os.environ["BUCKET_NAME"]


def lambda_handler(event, context):
    bucket = event.get("bucket") or BUCKET_NAME
    key_trusted = event.get("camada_trusted") or event.get("key")

    if not key_trusted:
        raise ValueError("Chave 'camada_trusted' ausente no evento de entrada.")

    objeto = s3_client.get_object(Bucket=bucket, Key=key_trusted)
    conteudo_bruto = objeto["Body"].read()
    texto_ndjson = (
        gzip.decompress(conteudo_bruto).decode("utf-8")
        if key_trusted.endswith(".gz")
        else conteudo_bruto.decode("utf-8")
    )

    agregado_ug = defaultdict(
        lambda: {
            "codigo_ug": "",
            "nome_ug": "",
            "codigo_orgao_superior": "",
            "nome_orgao_superior": "",
            "ano_extrato": "",
            "mes_extrato": "",
            "qtd_transacoes": 0,
            "qtd_compras": 0,
            "qtd_saques": 0,
            "qtd_sigilosos": 0,
            "qtd_anomalias": 0,
            "valor_total": 0.0,
            "valor_compras": 0.0,
            "valor_saques": 0.0,
            "maior_transacao": 0.0,
        }
    )

    contagem_motivos = Counter()
    anomalias_detalhe = []
    total_geral = 0.0
    total_transacoes = 0
    total_sigilosos = 0
    ano_extrato = "0000"
    mes_extrato = "00"
    gerado_em = datetime.now(timezone.utc).isoformat()

    for linha in texto_ndjson.splitlines():
        if not linha.strip():
            continue

        reg = json.loads(linha)
        total_transacoes += 1
        valor = float(reg.get("valor_transacao", 0.0))
        total_geral += valor

        ano_extrato = str(reg.get("ano_extrato", "0000")).zfill(4)
        mes_extrato = str(reg.get("mes_extrato", "00")).zfill(2)
        cod_ug = reg.get("codigo_ug", "DESCONHECIDO")
        tipo_tx = reg.get("tipo_transacao", "").upper()
        eh_saque = "SAQUE" in tipo_tx
        eh_sigiloso = bool(reg.get("flag_sigiloso", False))
        eh_anomalia = bool(reg.get("flag_anomalia", False))

        if eh_sigiloso:
            total_sigilosos += 1

        ug = agregado_ug[cod_ug]
        ug["codigo_ug"] = cod_ug
        ug["nome_ug"] = reg.get("nome_ug", "")
        ug["codigo_orgao_superior"] = reg.get("codigo_orgao_superior", "")
        ug["nome_orgao_superior"] = reg.get("nome_orgao_superior", "")
        ug["ano_extrato"] = ano_extrato
        ug["mes_extrato"] = mes_extrato
        ug["qtd_transacoes"] += 1
        ug["valor_total"] = round(ug["valor_total"] + valor, 2)

        if valor > ug["maior_transacao"]:
            ug["maior_transacao"] = round(valor, 2)

        if eh_saque:
            ug["qtd_saques"] += 1
            ug["valor_saques"] = round(ug["valor_saques"] + valor, 2)
        else:
            ug["qtd_compras"] += 1
            ug["valor_compras"] = round(ug["valor_compras"] + valor, 2)

        if eh_sigiloso:
            ug["qtd_sigilosos"] += 1

        if eh_anomalia:
            ug["qtd_anomalias"] += 1
            motivos = reg.get("motivos_auditoria", [])
            for m in motivos:
                contagem_motivos[m] += 1
            anomalias_detalhe.append(
                {
                    "ano_extrato": ano_extrato,
                    "mes_extrato": mes_extrato,
                    "codigo_ug": cod_ug,
                    "nome_ug": reg.get("nome_ug", ""),
                    "nome_orgao_superior": reg.get("nome_orgao_superior", ""),
                    "cpf_portador": reg.get("cpf_portador", ""),
                    "nome_portador": reg.get("nome_portador", ""),
                    "documento_favorecido": reg.get("documento_favorecido", ""),
                    "nome_favorecido": reg.get("nome_favorecido", ""),
                    "tipo_transacao": reg.get("tipo_transacao", ""),
                    "data_transacao": reg.get("data_transacao", ""),
                    "valor_transacao": round(valor, 2),
                    "motivos_auditoria": motivos,
                    "gerado_em": gerado_em,
                }
            )

    lista_ugs = sorted(agregado_ug.values(), key=lambda x: x["valor_total"], reverse=True)
    for item in lista_ugs:
        item["gerado_em"] = gerado_em

    periodo_tag = f"{ano_extrato}{mes_extrato}"
    key_resumo_ug = (
        f"03-refined/resumo_ug/ano_extrato={ano_extrato}/mes_extrato={mes_extrato}/"
        f"resumo_ug_{periodo_tag}.json"
    )
    key_anomalias = (
        f"03-refined/anomalias_detalhe/ano_extrato={ano_extrato}/mes_extrato={mes_extrato}/"
        f"anomalias_{periodo_tag}.json"
    )

    corpo_resumo = "\n".join(json.dumps(row, ensure_ascii=False) for row in lista_ugs)
    s3_client.put_object(
        Bucket=bucket,
        Key=key_resumo_ug,
        Body=corpo_resumo.encode("utf-8"),
        ContentType="application/x-ndjson",
    )

    corpo_anomalias = "\n".join(json.dumps(row, ensure_ascii=False) for row in anomalias_detalhe)
    s3_client.put_object(
        Bucket=bucket,
        Key=key_anomalias,
        Body=corpo_anomalias.encode("utf-8"),
        ContentType="application/x-ndjson",
    )

    top_5_linhas = [
        f"- {u['codigo_ug']} ({u['nome_ug']}): R$ {u['valor_total']:,.2f} | Anomalias: {u['qtd_anomalias']}"
        for u in lista_ugs[:5]
    ]
    resumo_motivos = ", ".join(f"{k}: {v}" for k, v in contagem_motivos.items()) or "Nenhuma"

    assunto_sns = f"[CPGF GovSpend] Auditoria {mes_extrato}/{ano_extrato} - {len(anomalias_detalhe)} anomalias"
    mensagem_sns = (
        f"RELATORIO DE AUDITORIA CPGF - COMPETENCIA {mes_extrato}/{ano_extrato}\n"
        f"============================================================\n"
        f"Total de transacoes auditadas: {total_transacoes}\n"
        f"Volume financeiro total: R$ {total_geral:,.2f}\n"
        f"Transacoes sigilosas: {total_sigilosos}\n"
        f"Anomalias detectadas: {len(anomalias_detalhe)} ({resumo_motivos})\n"
        f"Unidades Gestoras distintas: {len(lista_ugs)}\n\n"
        f"TOP 5 UNIDADES GESTORAS POR VOLUME GASTO:\n"
        + "\n".join(top_5_linhas)
        + f"\n\nArtefatos gerados na camada Refined (S3):\n"
        f"- s3://{bucket}/{key_resumo_ug}\n"
        f"- s3://{bucket}/{key_anomalias}\n"
    )

    return {
        "status": "SUCESSO",
        "competencia": f"{ano_extrato}-{mes_extrato}",
        "total_transacoes": total_transacoes,
        "volume_total_brl": round(total_geral, 2),
        "total_ugs": len(lista_ugs),
        "total_anomalias": len(anomalias_detalhe),
        "resumo_motivos": dict(contagem_motivos),
        "refined_resumo_ug": key_resumo_ug,
        "refined_anomalias": key_anomalias,
        "assunto_sns": assunto_sns,
        "mensagem_sns": mensagem_sns,
    }
