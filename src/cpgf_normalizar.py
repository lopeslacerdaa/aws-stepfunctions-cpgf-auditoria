import csv
import gzip
import io
import json
import os
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import unquote_plus
import boto3

s3_client = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")

BUCKET_NAME = os.environ["BUCKET_NAME"]
DYNAMODB_TABLE = os.environ["DYNAMODB_TABLE"]

LIMITE_COMPRA_NACIONAL_PADRAO = 4800.0
LIMITE_SIGILOSO_PADRAO = 8700.0
LIMITE_SAQUE_NACIONAL_PADRAO = 1000.0
LIMITE_SAQUE_INTERNACIONAL_PADRAO = 4350.0
LIMITE_FAVORECIDO_SEM_ID_PADRAO = 1450.0

COLUNAS_OBRIGATORIAS = {
    "CÓDIGO UNIDADE GESTORA",
    "ANO EXTRATO",
    "MÊS EXTRATO",
    "TRANSAÇÃO",
    "VALOR TRANSAÇÃO",
}


def extrair_origem_s3(event: dict) -> tuple[str, str]:
    if "Records" in event and event["Records"]:
        registro = event["Records"][0]["s3"]
        return registro["bucket"]["name"], unquote_plus(registro["object"]["key"])
    if "detail" in event and "object" in event["detail"]:
        return event["detail"]["bucket"]["name"], unquote_plus(event["detail"]["object"]["key"])
    return event.get("bucket", BUCKET_NAME), unquote_plus(event["key"])


def decodificar_csv(conteudo_bytes: bytes) -> str:
    for encoding in ("latin-1", "utf-8-sig", "utf-8"):
        try:
            return conteudo_bytes.decode(encoding)
        except UnicodeDecodeError:
            continue
    return conteudo_bytes.decode("latin-1", errors="replace")


def converter_valor(valor_bruto: str) -> float:
    limpo = (valor_bruto or "").strip().replace(".", "").replace(",", ".")
    if not limpo:
        raise ValueError("Valor de transacao vazio")
    return float(Decimal(limpo))


def classificar_favorecido(documento: str, flag_sigiloso: bool) -> str:
    if flag_sigiloso:
        return "SIGILOSO"
    if documento == "-2":
        return "SAQUE_ATM"
    if documento == "-1" or not documento:
        return "SEM_INFORMACAO"
    if "*" in documento:
        return "CPF_MASCARADO"
    return "CNPJ"


def obter_parametros_ug(
    tabela,
    cache_ugs: dict,
    codigo_ug: str,
    nome_ug: str,
    codigo_orgao: str,
    nome_orgao: str,
) -> tuple[dict, bool]:
    if codigo_ug in cache_ugs:
        return cache_ugs[codigo_ug], False

    resposta = tabela.get_item(Key={"codigo_ug": codigo_ug})
    if "Item" in resposta:
        cache_ugs[codigo_ug] = resposta["Item"]
        return resposta["Item"], False

    novo_item = {
        "codigo_ug": codigo_ug,
        "nome_ug": nome_ug or "NAO INFORMADO",
        "codigo_orgao": codigo_orgao or "NAO INFORMADO",
        "nome_orgao": nome_orgao or "NAO INFORMADO",
        "status_auditoria": "ATIVA",
        "limite_saque": Decimal(str(int(LIMITE_SAQUE_NACIONAL_PADRAO))),
        "limite_transacao": Decimal(str(int(LIMITE_COMPRA_NACIONAL_PADRAO))),
        "origem_cadastro": "AUTO_INGESTAO",
        "atualizado_em": datetime.now(timezone.utc).isoformat(),
    }
    tabela.put_item(Item=novo_item)
    cache_ugs[codigo_ug] = novo_item
    return novo_item, True


def lambda_handler(event, context):
    bucket, key = extrair_origem_s3(event)
    nome_arquivo = os.path.basename(key)
    nome_base = os.path.splitext(nome_arquivo)[0]

    if not nome_arquivo or key.endswith("/"):
        return {"status": "IGNORADO", "motivo": "Chave de diretorio sem arquivo"}

    objeto = s3_client.get_object(Bucket=bucket, Key=key)
    texto_csv = decodificar_csv(objeto["Body"].read())

    leitor = csv.DictReader(io.StringIO(texto_csv), delimiter=";")
    cabecalho = {col.strip() for col in (leitor.fieldnames or [])}

    if not COLUNAS_OBRIGATORIAS.issubset(cabecalho):
        destino_quarentena = f"04-quarantine/{nome_arquivo}"
        s3_client.copy_object(
            Bucket=bucket,
            CopySource={"Bucket": bucket, "Key": key},
            Key=destino_quarentena,
        )
        raise ValueError(f"Schema invalido em {nome_arquivo}. Arquivo copiado para {destino_quarentena}.")

    tabela_ug = dynamodb.Table(DYNAMODB_TABLE)
    cache_ugs = {}
    registros_validos = []
    registros_quarentena = []
    ugs_novas = 0
    total_anomalias = 0
    ano_particao = "0000"
    mes_particao = "00"

    for numero_linha, linha_bruta in enumerate(leitor, start=2):
        linha = {k.strip(): (v.strip() if v is not None else "") for k, v in linha_bruta.items() if k}

        try:
            codigo_ug = linha.get("CÓDIGO UNIDADE GESTORA", "")
            if not codigo_ug:
                raise ValueError("Codigo da Unidade Gestora ausente")

            valor_transacao = converter_valor(linha.get("VALOR TRANSAÇÃO", ""))
            ano_extrato = linha.get("ANO EXTRATO", "").zfill(4)
            mes_extrato = linha.get("MÊS EXTRATO", "").zfill(2)
            ano_particao = ano_extrato
            mes_particao = mes_extrato

            documento_fav = linha.get("CNPJ OU CPF FAVORECIDO", "")
            nome_fav = linha.get("NOME FAVORECIDO", "")
            data_tx = linha.get("DATA TRANSAÇÃO", "")
            tipo_tx = linha.get("TRANSAÇÃO", "")
            tipo_tx_upper = tipo_tx.upper()

            flag_sigiloso = (
                "Sigiloso" in linha.values()
                or not data_tx
                or documento_fav.lower() == "sigiloso"
            )

            parametros_ug, criada_agora = obter_parametros_ug(
                tabela=tabela_ug,
                cache_ugs=cache_ugs,
                codigo_ug=codigo_ug,
                nome_ug=linha.get("NOME UNIDADE GESTORA", ""),
                codigo_orgao=linha.get("CÓDIGO ÓRGÃO", ""),
                nome_orgao=linha.get("NOME ÓRGÃO", ""),
            )
            if criada_agora:
                ugs_novas += 1

            motivos_auditoria = []
            if parametros_ug.get("status_auditoria") != "ATIVA":
                motivos_auditoria.append("UG_INATIVA_OU_BLOQUEADA")

            limite_saque_ug = float(parametros_ug.get("limite_saque", LIMITE_SAQUE_NACIONAL_PADRAO))
            limite_tx_ug = float(parametros_ug.get("limite_transacao", LIMITE_COMPRA_NACIONAL_PADRAO))
            if parametros_ug.get("origem_cadastro") == "AUTO_INGESTAO" and limite_tx_ug == 5000.0:
                limite_tx_ug = LIMITE_COMPRA_NACIONAL_PADRAO

            eh_saque = "SAQUE" in tipo_tx_upper
            eh_internacional = "INT$" in tipo_tx_upper

            if eh_saque:
                limite_saque_aplicavel = (
                    LIMITE_SAQUE_INTERNACIONAL_PADRAO if eh_internacional else limite_saque_ug
                )
                if valor_transacao > limite_saque_aplicavel:
                    motivos_auditoria.append("SAQUE_ACIMA_LIMITE")
            elif flag_sigiloso:
                if valor_transacao > LIMITE_SIGILOSO_PADRAO:
                    motivos_auditoria.append("SIGILOSO_ACIMA_LIMITE")
            else:
                if not eh_internacional and valor_transacao > limite_tx_ug:
                    motivos_auditoria.append("COMPRA_NACIONAL_ACIMA_LIMITE")
                if (
                    not eh_internacional
                    and documento_fav == "-1"
                    and valor_transacao > LIMITE_FAVORECIDO_SEM_ID_PADRAO
                ):
                    motivos_auditoria.append("FAVORECIDO_NAO_IDENTIFICADO_RELEVANTE")

            flag_anomalia = len(motivos_auditoria) > 0
            if flag_anomalia:
                total_anomalias += 1

            registros_validos.append(
                {
                    "codigo_orgao_superior": linha.get("CÓDIGO ÓRGÃO SUPERIOR", ""),
                    "nome_orgao_superior": linha.get("NOME ÓRGÃO SUPERIOR", ""),
                    "codigo_orgao": linha.get("CÓDIGO ÓRGÃO", ""),
                    "nome_orgao": linha.get("NOME ÓRGÃO", ""),
                    "codigo_ug": codigo_ug,
                    "nome_ug": linha.get("NOME UNIDADE GESTORA", ""),
                    "ano_extrato": ano_extrato,
                    "mes_extrato": mes_extrato,
                    "cpf_portador": linha.get("CPF PORTADOR", ""),
                    "nome_portador": linha.get("NOME PORTADOR", ""),
                    "documento_favorecido": documento_fav,
                    "nome_favorecido": nome_fav,
                    "categoria_favorecido": classificar_favorecido(documento_fav, flag_sigiloso),
                    "tipo_transacao": tipo_tx,
                    "data_transacao": data_tx,
                    "valor_transacao": valor_transacao,
                    "flag_sigiloso": flag_sigiloso,
                    "flag_anomalia": flag_anomalia,
                    "motivos_auditoria": motivos_auditoria,
                    "arquivo_origem": nome_arquivo,
                    "processado_em": datetime.now(timezone.utc).isoformat(),
                }
            )
        except (ValueError, InvalidOperation) as erro:
            registros_quarentena.append(
                {
                    "linha": numero_linha,
                    "erro": str(erro),
                    "dados_brutos": linha,
                }
            )

    caminho_trusted = f"02-trusted/ano_extrato={ano_particao}/mes_extrato={mes_particao}/{nome_base}.json.gz"
    buffer_gz = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer_gz, mode="wb") as gz:
        for reg in registros_validos:
            gz.write((json.dumps(reg, ensure_ascii=False) + "\n").encode("utf-8"))

    s3_client.put_object(
        Bucket=bucket,
        Key=caminho_trusted,
        Body=buffer_gz.getvalue(),
        ContentType="application/x-ndjson",
        ContentEncoding="gzip",
    )

    caminho_quarentena = None
    if registros_quarentena:
        caminho_quarentena = f"04-quarantine/ano_extrato={ano_particao}/mes_extrato={mes_particao}/{nome_base}_erros.json"
        s3_client.put_object(
            Bucket=bucket,
            Key=caminho_quarentena,
            Body=json.dumps(registros_quarentena, ensure_ascii=False, indent=2).encode("utf-8"),
            ContentType="application/json",
        )

    caminho_historico = f"01-raw/historical/{nome_arquivo}"
    if key.startswith("01-raw/incoming/"):
        s3_client.copy_object(
            Bucket=bucket,
            CopySource={"Bucket": bucket, "Key": key},
            Key=caminho_historico,
        )
        s3_client.delete_object(Bucket=bucket, Key=key)

    return {
        "status": "SUCESSO",
        "arquivo_origem": key,
        "arquivo_arquivado": caminho_historico,
        "camada_trusted": caminho_trusted,
        "camada_quarentena": caminho_quarentena,
        "total_registros": len(registros_validos) + len(registros_quarentena),
        "registros_validos": len(registros_validos),
        "registros_quarentena": len(registros_quarentena),
        "total_anomalias": total_anomalias,
        "ugs_novas_cadastradas": ugs_novas,
    }
