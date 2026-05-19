"""Serviço de conciliação com lógica completa no backend.

Este módulo conecta-se ao Databricks sob demanda para coletar os dados
do período solicitado, calcula os agregados necessários e expõe utilidades
para exportação e integração com Azure OpenAI.
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import re
import sys
import time
import unicodedata
import zipfile
from dataclasses import dataclass
from decimal import Decimal
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pandas as pd
from aiohttp import ClientSession, ClientTimeout
from dotenv import load_dotenv

try:
    from databricks import sql as databricks_sql  # type: ignore
except ImportError:  # pragma: no cover - dependencia opcional
    databricks_sql = None

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv((ROOT_DIR / ".env"))

RESUMO_QUERY = """
WITH VW_A AS (
    SELECT
      DATE(DT_MOVTO) AS dt_movto,
      LPAD(REGEXP_REPLACE(CAST(CLIENTE AS STRING), '^0+', ''), 10, '0') AS cliente_norm,
      CAST(DATE_FORMAT(DATE(DT_MOVTO), 'yyyyMMdd') AS BIGINT) AS atribuicao,
      MAX(TP_TRAN_VC) AS tp_tran_vc,
      CONCAT_WS(
        ' | ',
        SORT_ARRAY(
          COLLECT_SET(
            COALESCE(
              NULLIF(TRIM(CAST(NO_DOC AS STRING)), ''),
              NULLIF(TRIM(CAST(DOCUMENTO AS STRING)), ''),
              NULLIF(TRIM(CAST(NO_NF AS STRING)), '')
            )
          )
        )
      ) AS documento_vc,
      CONCAT_WS(
        ' | ',
        SORT_ARRAY(COLLECT_SET(NULLIF(TRIM(CAST(CEN AS STRING)), '')))
      ) AS cen_zvc,
      SUM(VALOR_DO_VC) AS valor_do_vc
    FROM planejamento_controle.gold.zvc_extrato
    WHERE DATE(DT_MOVTO) BETWEEN DATE(?) AND DATE(?)
    GROUP BY 1, 2, 3
),
VW_B AS (
    SELECT
      COALESCE(DATE(DATA_LANCAMENTO), TO_DATE(CAST(ATRIBUICAO AS STRING), 'yyyyMMdd')) AS dt_movto,
      LPAD(REGEXP_REPLACE(CAST(CLIENTE AS STRING), '^0+', ''), 10, '0') AS cliente_norm,
      CAST(ATRIBUICAO AS BIGINT) AS atribuicao,
      MAX(TIPO_DOCUMENTO) AS tipo_documento,
      CONCAT_WS(
        ' | ',
        SORT_ARRAY(
          COLLECT_SET(
            COALESCE(
              NULLIF(TRIM(CAST(N_DOCUMENTO AS STRING)), ''),
              NULLIF(TRIM(CAST(CHAVE_REFERENCIA AS STRING)), ''),
              NULLIF(TRIM(CAST(CHAVE_LANCAMENTO AS STRING)), '')
            )
          )
        )
      ) AS documento_razao,
      CONCAT_WS(
        ' | ',
        SORT_ARRAY(COLLECT_SET(NULLIF(TRIM(CAST(CENTRO_CUSTO AS STRING)), '')))
      ) AS centro_custo_razao,
      SUM(MONTANTE_MI) AS montante_mi
    FROM planejamento_controle.gold.razao_extrato_vale_credito
    WHERE COALESCE(DATE(DATA_LANCAMENTO), TO_DATE(CAST(ATRIBUICAO AS STRING), 'yyyyMMdd'))
      BETWEEN DATE(?) AND DATE(?)
    GROUP BY 1, 2, 3
),
COMBINADO AS (
    SELECT
      COALESCE(A.dt_movto, B.dt_movto, TO_DATE(CAST(COALESCE(A.atribuicao, B.atribuicao) AS STRING), 'yyyyMMdd')) AS dt_movto,
      COALESCE(A.cliente_norm, B.cliente_norm) AS cliente_norm,
      COALESCE(A.atribuicao, B.atribuicao) AS atribuicao,
      A.tp_tran_vc AS tp_tran_vc,
      B.tipo_documento AS tipo_documento,
      A.documento_vc AS documento_vc,
      B.documento_razao AS documento_razao,
      A.cen_zvc AS cen_zvc,
      B.centro_custo_razao AS centro_custo_razao,
      COALESCE(A.valor_do_vc, 0.0) AS valor_do_vc,
      COALESCE(B.montante_mi, 0.0) AS montante_mi
    FROM VW_A A
    FULL OUTER JOIN VW_B B
      ON A.cliente_norm = B.cliente_norm
     AND A.atribuicao = B.atribuicao
)
SELECT
  dt_movto,
  cliente_norm,
  atribuicao,
  tp_tran_vc,
  tipo_documento,
  documento_vc,
  documento_razao,
  cen_zvc,
  centro_custo_razao,
  valor_do_vc,
  montante_mi,
  CAST(valor_do_vc + montante_mi AS DOUBLE) AS diff,
  CASE WHEN (valor_do_vc + montante_mi) = 0 THEN 'CONCILIADO' ELSE 'DIFERENCA' END AS status
FROM COMBINADO
WHERE dt_movto BETWEEN DATE(?) AND DATE(?)
"""

RESUMO_QUERY_EXPORT_DIFERENCAS = """
WITH VW_A AS (
    SELECT
      DATE(DT_MOVTO) AS dt_movto,
      COALESCE(LPAD(REGEXP_REPLACE(CAST(CLIENTE AS STRING), '^0+', ''), 10, '0'), '0000000000') AS cliente_norm,
      CAST(DATE_FORMAT(DATE(DT_MOVTO), 'yyyyMMdd') AS BIGINT) AS atribuicao,
      MAX(TP_TRAN_VC) AS tp_tran_vc,
      CONCAT_WS(
        ' | ',
        SORT_ARRAY(
          COLLECT_SET(
            COALESCE(
              NULLIF(TRIM(CAST(NO_DOC AS STRING)), ''),
              NULLIF(TRIM(CAST(DOCUMENTO AS STRING)), ''),
              NULLIF(TRIM(CAST(NO_NF AS STRING)), '')
            )
          )
        )
      ) AS documento_vc,
      CONCAT_WS(
        ' | ',
        SORT_ARRAY(COLLECT_SET(NULLIF(TRIM(CAST(CEN AS STRING)), '')))
      ) AS cen_zvc,
      SUM(VALOR_DO_VC) AS valor_do_vc
    FROM planejamento_controle.gold.zvc_extrato
    WHERE DATE(DT_MOVTO) BETWEEN DATE(?) AND DATE(?)
    GROUP BY 1, 2, 3
),
VW_B AS (
    SELECT
      COALESCE(DATE(DATA_LANCAMENTO), TO_DATE(CAST(ATRIBUICAO AS STRING), 'yyyyMMdd')) AS dt_movto,
      COALESCE(LPAD(REGEXP_REPLACE(CAST(CLIENTE AS STRING), '^0+', ''), 10, '0'), '0000000000') AS cliente_norm,
      CAST(ATRIBUICAO AS BIGINT) AS atribuicao,
      MAX(TIPO_DOCUMENTO) AS tipo_documento,
      CONCAT_WS(
        ' | ',
        SORT_ARRAY(
          COLLECT_SET(
            COALESCE(
              NULLIF(TRIM(CAST(N_DOCUMENTO AS STRING)), ''),
              NULLIF(TRIM(CAST(CHAVE_REFERENCIA AS STRING)), ''),
              NULLIF(TRIM(CAST(CHAVE_LANCAMENTO AS STRING)), '')
            )
          )
        )
      ) AS documento_razao,
      CONCAT_WS(
        ' | ',
        SORT_ARRAY(COLLECT_SET(NULLIF(TRIM(CAST(CENTRO_CUSTO AS STRING)), '')))
      ) AS centro_custo_razao,
      SUM(MONTANTE_MI) AS montante_mi
    FROM planejamento_controle.gold.razao_extrato_vale_credito
    WHERE COALESCE(DATE(DATA_LANCAMENTO), TO_DATE(CAST(ATRIBUICAO AS STRING), 'yyyyMMdd'))
      BETWEEN DATE(?) AND DATE(?)
    GROUP BY 1, 2, 3
),
COMBINADO AS (
    SELECT
      COALESCE(A.dt_movto, B.dt_movto, TO_DATE(CAST(COALESCE(A.atribuicao, B.atribuicao) AS STRING), 'yyyyMMdd')) AS dt_movto,
      COALESCE(A.cliente_norm, B.cliente_norm) AS cliente_norm,
      COALESCE(A.atribuicao, B.atribuicao) AS atribuicao,
      A.tp_tran_vc AS tp_tran_vc,
      B.tipo_documento AS tipo_documento,
      A.documento_vc AS documento_vc,
      B.documento_razao AS documento_razao,
      A.cen_zvc AS cen_zvc,
      B.centro_custo_razao AS centro_custo_razao,
      COALESCE(A.valor_do_vc, 0.0) AS valor_do_vc,
      COALESCE(B.montante_mi, 0.0) AS montante_mi
    FROM VW_A A
    FULL OUTER JOIN VW_B B
      ON (
          (A.cliente_norm = B.cliente_norm)
          OR (A.cliente_norm IS NULL AND B.cliente_norm IS NULL)
      )
     AND A.atribuicao = B.atribuicao
)
SELECT
  dt_movto,
  cliente_norm,
  atribuicao,
  tp_tran_vc,
  tipo_documento,
  documento_vc,
  documento_razao,
  cen_zvc,
  centro_custo_razao,
  valor_do_vc,
  montante_mi,
  CAST(valor_do_vc + montante_mi AS DOUBLE) AS diff,
  CASE WHEN (valor_do_vc + montante_mi) = 0 THEN 'CONCILIADO' ELSE 'DIFERENCA' END AS status
FROM COMBINADO
WHERE dt_movto BETWEEN DATE(?) AND DATE(?)
"""

BOUNDS_QUERY = """
WITH A AS (
    SELECT MIN(DATE(DT_MOVTO)) AS min_dt, MAX(DATE(DT_MOVTO)) AS max_dt
    FROM planejamento_controle.gold.zvc_extrato
),
B AS (
    SELECT
      MIN(TO_DATE(CAST(ATRIBUICAO AS STRING), 'yyyyMMdd')) AS min_dt,
      MAX(TO_DATE(CAST(ATRIBUICAO AS STRING), 'yyyyMMdd')) AS max_dt
    FROM planejamento_controle.gold.razao_extrato_vale_credito
    WHERE ATRIBUICAO IS NOT NULL
),
UNIONED AS (
    SELECT min_dt, max_dt FROM A
    UNION ALL
    SELECT min_dt, max_dt FROM B
)
SELECT MIN(min_dt) AS min_dt, MAX(max_dt) AS max_dt FROM UNIONED
"""

VW_A_DETAIL_QUERY = """
WITH CTE_ZVC_DOC_IN AS (
    SELECT
      *,
      CAST(REPLACE(DT_MOVTO, '-', '') AS BIGINT) AS ATRIBUICAO,
      ROW_NUMBER() OVER (
        PARTITION BY A.NO_DOC, A.CLIENTE, A.DT_MOVTO, A.VALOR_DO_VC
        ORDER BY A.DT_MOVTO, A.CLIENTE, A.NO_DOC
      ) AS RANK_DUP
    FROM planejamento_controle.gold.zvc_extrato A
),
CTE_ZVC_FINAL AS (
    SELECT
      LPAD(REGEXP_REPLACE(CAST(CLIENTE AS STRING), '^0+', ''), 10, '0') AS cliente_norm,
      CTE_ZVC_DOC_IN.*
    FROM CTE_ZVC_DOC_IN
)
SELECT *
FROM CTE_ZVC_FINAL
WHERE cliente_norm = ?
  AND ATRIBUICAO = ?
ORDER BY DT_MOVTO
"""

VW_B_DETAIL_QUERY = """
SELECT *
FROM (
    SELECT
      LPAD(REGEXP_REPLACE(CAST(CLIENTE AS STRING), '^0+', ''), 10, '0') AS cliente_norm,
      R.*
    FROM planejamento_controle.gold.razao_extrato_vale_credito R
) CTE_RAZAO_FINAL
WHERE cliente_norm = ?
  AND ATRIBUICAO = ?
ORDER BY DATA_DOCUMENTO
"""

VW_A_PERIOD_EXPORT_QUERY = """
WITH CTE_ZVC_DOC_IN AS (
    SELECT
      *,
      CAST(REPLACE(DT_MOVTO, '-', '') AS BIGINT) AS ATRIBUICAO,
      ROW_NUMBER() OVER (
        PARTITION BY A.NO_DOC, A.CLIENTE, A.DT_MOVTO, A.VALOR_DO_VC
        ORDER BY A.DT_MOVTO, A.CLIENTE, A.NO_DOC
      ) AS RANK_DUP
    FROM planejamento_controle.gold.zvc_extrato A
),
CTE_ZVC_FINAL AS (
    SELECT
      LPAD(REGEXP_REPLACE(CAST(CLIENTE AS STRING), '^0+', ''), 10, '0') AS cliente_norm,
      CTE_ZVC_DOC_IN.*
    FROM CTE_ZVC_DOC_IN
)
SELECT *
FROM CTE_ZVC_FINAL
WHERE DATE(DT_MOVTO) BETWEEN ? AND ?
ORDER BY cliente_norm, DT_MOVTO
"""

VW_B_PERIOD_EXPORT_QUERY = """
SELECT *
FROM (
    SELECT
      COALESCE(LPAD(REGEXP_REPLACE(CAST(CLIENTE AS STRING), '^0+', ''), 10, '0'), '0000000000') AS cliente_norm,
      R.*
    FROM planejamento_controle.gold.razao_extrato_vale_credito R
) CTE_RAZAO_FINAL
WHERE (
    (DATA_LANCAMENTO BETWEEN DATE(?) AND DATE(?))
)
ORDER BY cliente_norm, DATA_LANCAMENTO
"""

PIVOT_ANNUAL_QUERY = """
WITH VW_A AS (
  SELECT
    YEAR(TO_DATE(DT_MOVTO)) AS ANO,
    SUM(VALOR_DO_VC) AS TOTAL_VC
  FROM planejamento_controle.gold.zvc_extrato
  GROUP BY YEAR(TO_DATE(DT_MOVTO))
),
VW_B AS (
  SELECT
    YEAR(TO_DATE(DATA_LANCAMENTO)) AS ANO,
    SUM(MONTANTE_MI) AS TOTAL_MI
  FROM planejamento_controle.gold.razao_extrato_vale_credito
  GROUP BY YEAR(TO_DATE(DATA_LANCAMENTO))
),
COMBINADO AS (
  SELECT
    COALESCE(A.ANO, B.ANO) AS ANO,
    COALESCE(A.TOTAL_VC, 0) AS ZVC_EXTRATO,
    COALESCE(B.TOTAL_MI, 0) AS RAZAO
  FROM VW_A A
  FULL OUTER JOIN VW_B B ON A.ANO = B.ANO
)
SELECT
  ANO,
  ROUND(ZVC_EXTRATO, 2) AS ZVC_EXTRATO,
  ROUND(RAZAO, 2) AS RAZAO,
  ROUND(ZVC_EXTRATO + RAZAO, 2) AS DIFERENCA
FROM COMBINADO
WHERE ANO IS NOT NULL
ORDER BY ANO
"""

STATUS_LABELS = {
    "CONCILIADO": "Conciliado",
    "DIFERENCA": "Diferença",
}

MAX_CLIENTE_RANGE_DAYS = 4
DEFAULT_MAX_ROWS = int(os.environ.get("RECON_API_MAX_ROWS", "2000"))
DEFAULT_MAX_CLIENTES_META = int(os.environ.get("RECON_API_MAX_CLIENTES", "500"))


@dataclass(frozen=True)
class DatabricksConfig:
    server_hostname: str
    http_path: str
    access_token: str
    catalog: Optional[str] = None
    schema: Optional[str] = None

    def to_connection_kwargs(self) -> Dict[str, Any]:
        kwargs: Dict[str, Any] = {
            "server_hostname": self.server_hostname,
            "http_path": self.http_path,
            "access_token": self.access_token,
        }
        if self.catalog:
            kwargs["catalog"] = self.catalog
        if self.schema:
            kwargs["schema"] = self.schema
        return kwargs


@dataclass(frozen=True)
class AzureOpenAIConfig:
    endpoint: str
    key: str
    deployment: str
    api_version: str

    def url(self) -> str:
        endpoint = self.endpoint.rstrip("/")
        return f"{endpoint}/openai/deployments/{self.deployment}/chat/completions?api-version={self.api_version}"

    def headers(self) -> Dict[str, str]:
        return {"Content-Type": "application/json", "api-key": self.key}


@dataclass
class PeriodResult:
    periodo_df: pd.DataFrame
    diferenca_df: pd.DataFrame
    status_summary: pd.DataFrame
    resumo_por_dia: pd.DataFrame
    clientes_periodo_df: pd.DataFrame
    resumo_tp_tran_vc: pd.DataFrame
    resumo_total: pd.DataFrame

    @property
    def empty(self) -> bool:
        return self.periodo_df.empty


def load_databricks_config(env: Optional[Dict[str, str]] = None) -> Optional[DatabricksConfig]:
    data = env or os.environ
    server = data.get("DATABRICKS_SERVER_HOSTNAME")
    http_path = data.get("DATABRICKS_HTTP_PATH")
    token = data.get("DATABRICKS_ACCESS_TOKEN")
    if not all([server, http_path, token]):
        return None
    return DatabricksConfig(
        server_hostname=server,
        http_path=http_path,
        access_token=token,


    )


def load_azure_openai_config(env: Optional[Dict[str, str]] = None) -> Optional[AzureOpenAIConfig]:
    data = env or os.environ
    endpoint = data.get("AZURE_OPENAI_ENDPOINT")
    key = data.get("AZURE_OPENAI_KEY")
    deployment = data.get("AZURE_OPENAI_DEPLOYMENT")
    if not (endpoint and key and deployment):
        return None
    api_version = data.get("AZURE_OPENAI_API_VERSION") or "2024-08-01-preview"
    return AzureOpenAIConfig(endpoint=endpoint, key=key, deployment=deployment, api_version=api_version)


async def call_azure_openai_async(
    messages: List[Dict[str, str]],
    config: AzureOpenAIConfig,
    temperature: float = 0.1,
    max_tokens: int = 600,
) -> str:
    payload = {"messages": messages, "temperature": temperature, "max_tokens": max_tokens}
    timeout = ClientTimeout(total=120)
    async with ClientSession(timeout=timeout) as session:
        async with session.post(config.url(), headers=config.headers(), json=payload) as resp:
            if resp.status != 200:
                body = await resp.text()
                raise RuntimeError(f"Falha na chamada Azure OpenAI ({resp.status}): {body}")
            data = await resp.json()
    choices = data.get("choices", [])
    if not choices:
        return "Não recebi conteúdo da resposta."
    message = choices[0].get("message", {})
    content = (message.get("content") or "").strip()
    usage = data.get("usage")
    if usage:
        content += (
            "\n\n---\n"
            f"(prompt_tokens={usage.get('prompt_tokens')}, completion_tokens={usage.get('completion_tokens')}, "
            f"total_tokens={usage.get('total_tokens')})"
        )
    return content or "Não recebi conteúdo da resposta."


def call_azure_openai(messages: List[Dict[str, str]], config: AzureOpenAIConfig) -> str:
    return asyncio.run(call_azure_openai_async(messages, config))


def _normalize_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (pd.Timestamp, datetime)):
        return value.to_pydatetime().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (pd.Series, pd.DataFrame)):
        return value.to_dict()
    try:
        if pd.isna(value):
            return None
    except TypeError:
        pass
    return value.item() if hasattr(value, "item") else value


def _serialize_dataframe(df: pd.DataFrame) -> List[Dict[str, Any]]:
    if df is None or df.empty:
        return []
    return [{col: _normalize_value(val) for col, val in row.items()} for row in df.to_dict(orient="records")]


def _dataframe_to_csv_bytes(df: pd.DataFrame) -> bytes:
    if df is None or df.empty:
        return b""
    buffer = io.StringIO()
    prepared = df.copy()
    for column in prepared.columns:
        series = prepared[column]
        if series.dtype == "object" and series.map(lambda value: isinstance(value, Decimal)).any():
            prepared[column] = series.map(lambda value: float(value) if isinstance(value, Decimal) else value)
    prepared.to_csv(buffer, index=False, float_format="%.2f")
    return buffer.getvalue().encode("utf-8")


def format_currency(value: Optional[float]) -> str:
    if value is None or pd.isna(value):
        return "R$ 0,00"
    return f"R$ {float(value):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def label_status(value: Optional[str]) -> str:
    if not value:
        return STATUS_LABELS.get("DIFERENCA", "Diferença")
    normalized = str(value).strip().upper()
    return STATUS_LABELS.get(normalized, STATUS_LABELS.get("DIFERENCA", "Diferença"))


def _status_from_diff(value: Optional[float]) -> str:
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return "DIFERENCA"
    return "CONCILIADO" if pd.notna(numeric) and numeric == 0 else "DIFERENCA"


def _prepare_resumo_df(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    if "status" not in df.columns:
        df["status"] = df["diff"].apply(_status_from_diff)
    df["status"] = df["status"].astype(str).str.upper().replace({"": "DIFERENCA", "NAN": "DIFERENCA"})
    df["status_label"] = df["status"].map(label_status)
    df["dt_movto"] = pd.to_datetime(df["dt_movto"]).dt.date
    df["abs_diff"] = df["diff"].abs()
    return df


def _build_flag_lookup(periodo_df: pd.DataFrame) -> Dict[Tuple[str, str], str]:
    if periodo_df.empty:
        return {}
    subset = periodo_df[["cliente_norm", "atribuicao", "status"]].copy()
    subset["cliente_norm"] = subset["cliente_norm"].astype(str).str.strip()
    subset["atribuicao"] = subset["atribuicao"].astype(str).str.strip()
    subset["flag_conciliado"] = subset["status"].astype(str).str.upper().eq("CONCILIADO")
    subset["flag_conciliado"] = subset["flag_conciliado"].map({True: "Conciliado", False: "Nao conciliado"})
    subset = subset.drop_duplicates(subset=["cliente_norm", "atribuicao"])
    return {
        (row["cliente_norm"], row["atribuicao"]): row["flag_conciliado"]
        for _, row in subset.iterrows()
    }


def _append_flag_column(df: pd.DataFrame, flag_lookup: Dict[Tuple[str, str], str]) -> pd.DataFrame:
    df = df.copy()
    if df.empty:
        df["flag_conciliado"] = pd.Series(dtype="object")
        return df
    cols_lower = {col.lower(): col for col in df.columns}
    cliente_col = cols_lower.get("cliente_norm")
    atribuicao_col = cols_lower.get("atribuicao")
    if not cliente_col or not atribuicao_col:
        df["flag_conciliado"] = "Nao conciliado"
        return df
    cliente_values = df[cliente_col].astype(str).str.strip()
    atribuicao_values = df[atribuicao_col].astype(str).str.strip()
    flags = [
        flag_lookup.get((cliente, atribuicao), "Nao conciliado")
        for cliente, atribuicao in zip(cliente_values, atribuicao_values)
    ]
    df["flag_conciliado"] = flags
    return df


CHAT_DIGIT_RE = re.compile(r"\b\d{4,}\b")
CHAT_ISO_DATE_RE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
CHAT_BR_DATE_RE = re.compile(r"\b\d{1,2}/\d{1,2}/\d{4}\b")


def _normalize_text_for_chat(value: str) -> str:
    if not value:
        return ""
    normalized = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in normalized if not unicodedata.combining(ch)).lower()


def _parse_chat_dates(question: str) -> List[date]:
    dates: List[date] = []
    for raw in CHAT_ISO_DATE_RE.findall(question):
        try:
            dates.append(date.fromisoformat(raw))
        except ValueError:
            continue
    for raw in CHAT_BR_DATE_RE.findall(question):
        try:
            parsed = datetime.strptime(raw, "%d/%m/%Y").date()
        except ValueError:
            continue
        dates.append(parsed)
    return dates


def _filter_dataframe_for_chat(df: pd.DataFrame, question: str) -> Tuple[pd.DataFrame, Dict[str, Any], bool]:
    if df.empty or not question.strip():
        return df, {"descricao": "sem filtros especificos"}, False
    normalized = _normalize_text_for_chat(question)
    filters_info: Dict[str, Any] = {}
    filtered = df
    applied = False

    cliente_values = {str(value) for value in df.get("cliente_norm", pd.Series(dtype=object)).astype(str).unique()}
    atribuicao_values = {str(value) for value in df.get("atribuicao", pd.Series(dtype=object)).astype(str).unique()}

    digit_tokens = set(CHAT_DIGIT_RE.findall(question))
    if digit_tokens:
        matched_clients = sorted(token for token in digit_tokens if token in cliente_values)
        if matched_clients and "cliente_norm" in filtered.columns:
            filtered = filtered[filtered["cliente_norm"].astype(str).isin(matched_clients)]
            filters_info["clientes"] = matched_clients
            applied = True
        matched_atribuicoes = sorted(token for token in digit_tokens if token in atribuicao_values)
        if matched_atribuicoes and "atribuicao" in filtered.columns:
            filtered = filtered[filtered["atribuicao"].astype(str).isin(matched_atribuicoes)]
            filters_info["atribuicoes"] = matched_atribuicoes
            applied = True

    dates = _parse_chat_dates(question)
    if dates and "dt_movto" in filtered.columns:
        unique_dates = sorted({d for d in dates if isinstance(d, date)})
        if unique_dates:
            if len(unique_dates) == 1:
                target = unique_dates[0]
                filtered = filtered[filtered["dt_movto"] == target]
                filters_info["datas"] = [target.isoformat()]
            else:
                inicio, fim = unique_dates[0], unique_dates[-1]
                mask = (filtered["dt_movto"] >= inicio) & (filtered["dt_movto"] <= fim)
                filtered = filtered.loc[mask]
                filters_info["datas"] = [inicio.isoformat(), fim.isoformat()]
            applied = True

    status_filters: List[str] = []
    if "nao concili" in normalized or "nao-concili" in normalized or "diferenc" in normalized:
        status_filters.append("DIFERENCA")
    if "conciliad" in normalized and "nao concili" not in normalized and "nao-concili" not in normalized:
        status_filters.append("CONCILIADO")
    if status_filters and "status" in filtered.columns:
        status_set = {status.upper() for status in status_filters}
        filtered = filtered[filtered["status"].astype(str).str.upper().isin(status_set)]
        filters_info["status"] = sorted(status_set)
        applied = True

    if applied and filtered.empty:
        filters_info["descricao"] = "Nenhum registro encontrado para os filtros sugeridos; exibindo período completo."
        return df, filters_info, False

    if not applied:
        filters_info.setdefault("descricao", "sem filtros especificos")

    return filtered, filters_info, applied


def _compute_status_summary(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    summary = (
        df.groupby("status", dropna=False)
        .agg(
            registros=("cliente_norm", "count"),
            clientes=("cliente_norm", pd.Series.nunique),
            total_diff=("diff", "sum"),
            total_abs_diff=("abs_diff", "sum"),
        )
        .reset_index()
    )
    summary["Status"] = summary["status"].map(label_status)
    summary = summary.rename(
        columns={
            "registros": "Qtde registros",
            "clientes": "Qtde clientes",
            "total_diff": "Total diff",
            "total_abs_diff": "Total |diff|",
        }
    ).drop(columns=["status"])
    return summary.sort_values("Status")


def _compute_resumo_por_dia(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    resumo = (
        df.groupby(["dt_movto", "status"], dropna=False)
        .agg(
            registros=("cliente_norm", "count"),
            clientes=("cliente_norm", pd.Series.nunique),
            total_diff=("diff", "sum"),
            total_abs_diff=("abs_diff", "sum"),
        )
        .reset_index()
    )
    resumo["Status"] = resumo["status"].map(label_status)
    resumo = resumo.rename(
        columns={
            "dt_movto": "Data",
            "registros": "Qtde registros",
            "clientes": "Qtde clientes",
            "total_diff": "Total diff",
            "total_abs_diff": "Total |diff|",
        }
    ).drop(columns=["status"])
    resumo["Data"] = resumo["Data"].apply(lambda d: d.strftime("%Y-%m-%d"))
    return resumo.sort_values(["Data", "Status"])


def _compute_clientes_periodo(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    source_df = df.copy()
    for column in ["documento_vc", "documento_razao", "cen_zvc", "centro_custo_razao"]:
        if column not in source_df.columns:
            source_df[column] = ""
    clientes_df = source_df[
        [
            "dt_movto",
            "cliente_norm",
            "atribuicao",
            "tp_tran_vc",
            "tipo_documento",
            "documento_vc",
            "documento_razao",
            "cen_zvc",
            "centro_custo_razao",
            "status_label",
            "valor_do_vc",
            "montante_mi",
            "diff",
            "abs_diff",
        ]
    ].rename(
        columns={
            "dt_movto": "Data",
            "cliente_norm": "Cliente",
            "atribuicao": "Atribuição",
            "tp_tran_vc": "TP_TRAN_VC",
            "tipo_documento": "TIPO_DOCUMENTO",
            "documento_vc": "Documento VC (A)",
            "documento_razao": "Documento Razao (B)",
            "cen_zvc": "CEN ZVC (A)",
            "centro_custo_razao": "CENTRO_CUSTO Razao (B)",
            "status_label": "Status",
            "valor_do_vc": "Valor VC (A)",
            "montante_mi": "Montante MI (B)",
            "diff": "diff (A + B)",
            "abs_diff": "|diff|",
        }
    )
    clientes_df["Data"] = clientes_df["Data"].apply(lambda d: d.strftime("%Y-%m-%d"))
    cen_zvc = clientes_df["CEN ZVC (A)"].fillna("").astype(str).str.strip()
    centro_custo_razao = clientes_df["CENTRO_CUSTO Razao (B)"].fillna("").astype(str).str.strip()
    centro_custo = centro_custo_razao.where(centro_custo_razao.ne(""), cen_zvc)
    clientes_df.insert(
        clientes_df.columns.get_loc("CENTRO_CUSTO Razao (B)") + 1,
        "Centro Custo",
        centro_custo,
    )
    return clientes_df.sort_values(["Data", "Cliente", "|diff|"], ascending=[True, True, False])


def _compute_clientes_periodo_nao_conciliado(df: pd.DataFrame) -> pd.DataFrame:
    clientes_df = _compute_clientes_periodo(df)
    if clientes_df.empty:
        return clientes_df

    prepared = clientes_df.copy()
    group_columns = ["Data", "Cliente"]
    diff_column = "diff (A + B)"
    key_column = "Chave Data_Cliente"
    group_diff_column = "Diff Data_Cliente"

    prepared[diff_column] = pd.to_numeric(prepared[diff_column], errors="coerce").fillna(0.0)
    group_diff = prepared.groupby(group_columns, dropna=False)[diff_column].transform("sum").round(2)
    key_values = prepared["Data"].astype(str).str.strip() + "_" + prepared["Cliente"].astype(str).str.strip()

    prepared.insert(prepared.columns.get_loc("Cliente") + 1, key_column, key_values)
    prepared[group_diff_column] = group_diff
    prepared = prepared[group_diff.ne(0)].copy()
    return prepared.sort_values(
        ["Data", "Cliente", group_diff_column, "|diff|"],
        ascending=[True, True, False, False],
    )


def _compute_resumo_total(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    resumo = (
        df.groupby(["cliente_norm", "status_label"], dropna=False)
        .agg(
            atribuicoes=("atribuicao", "nunique"),
            registros=("atribuicao", "count"),
            total_diff=("diff", "sum"),
            total_abs_diff=("abs_diff", "sum"),
        )
        .reset_index()
        .rename(
            columns={
                "cliente_norm": "Cliente",
                "status_label": "Status",
                "atribuicoes": "Qtde atribuições",
                "registros": "Qtde registros",
                "total_diff": "Total diff",
                "total_abs_diff": "Total |diff|",
            }
        )
    )
    return resumo.sort_values(["Status", "Total |diff|"], ascending=[True, False])


def _compute_resumo_tp_tran_vc(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    working = df.copy()
    if "dt_movto" in working.columns:
        dt_series = pd.to_datetime(working["dt_movto"], errors="coerce")
    else:
        dt_series = pd.Series([pd.NaT] * len(working))
    working["Ano"] = dt_series.dt.year
    working["Mes"] = dt_series.dt.month
    resumo = (
        working.groupby(["Ano", "Mes", "tp_tran_vc"], dropna=False)
        .agg(
            registros=("cliente_norm", "count"),
            clientes=("cliente_norm", pd.Series.nunique),
            total_diff=("diff", "sum"),
            total_abs_diff=("abs_diff", "sum"),
        )
        .reset_index()
        .rename(
            columns={
                "tp_tran_vc": "TP_TRAN_VC",
                "registros": "Qtde registros",
                "clientes": "Qtde clientes",
                "total_diff": "Total diff",
                "total_abs_diff": "Total |diff|",
            }
        )
    )
    resumo["TP_TRAN_VC"] = resumo["TP_TRAN_VC"].apply(
        lambda value: "Sem TP_TRAN_VC" if pd.isna(value) or str(value).strip() == "" else str(value).strip()
    )
    resumo = resumo[
        ["Mes", "Ano", "TP_TRAN_VC", "Qtde registros", "Qtde clientes", "Total diff", "Total |diff|"]
    ]
    return resumo.sort_values(["Ano", "Mes", "Total |diff|"], ascending=[True, True, False])


def build_chat_context(
    inicio: date,
    fim: date,
    result: PeriodResult,
    question: Optional[str] = None,
) -> str:
    base_filters: Dict[str, Any] = {"descricao": "sem filtros especificos"}
    df = result.periodo_df
    if df.empty:
        empty_context = {
            "periodo": {"inicio": inicio.isoformat(), "fim": fim.isoformat()},
            "pergunta": question or "",
            "totais": {"registros_periodo": 0, "registros_contexto": 0, "aplicou_filtros": False},
            "filtros_aplicados": base_filters,
            "mensagem": "Nenhum dado disponível para o período consultado.",
            "status_por_periodo": [],
            "clientes_com_maior_diferenca": [],
            "maiores_diferencas": [],
            "amostra_registros": [],
        }
        payload = json.dumps(empty_context, ensure_ascii=False)
        return payload if len(payload) <= 12000 else payload[:12000]

    filtered_df = df
    filters_info = base_filters.copy()
    applied_filters = False
    if question:
        filtered_df, filters_info, applied_filters = _filter_dataframe_for_chat(df, question)

    if filtered_df.empty:
        filtered_df = df
        filters_info.setdefault(
            "descricao",
            "Nenhum registro encontrado para os filtros sugeridos; exibindo período completo.",
        )
        applied_filters = False

    if applied_filters:
        status_summary_df = _compute_status_summary(filtered_df)
        resumo_total_df = _compute_resumo_total(filtered_df)
    else:
        status_summary_df = result.status_summary
        resumo_total_df = result.resumo_total

    clientes_maiores_df = (
        resumo_total_df.sort_values("Total |diff|", ascending=False).head(10)
        if not resumo_total_df.empty
        else pd.DataFrame()
    )
    maiores_diferencas_df = (
        filtered_df.sort_values("abs_diff", ascending=False)
        .loc[
            :,
            [
                "dt_movto",
                "cliente_norm",
                "atribuicao",
                "valor_do_vc",
                "montante_mi",
                "diff",
                "abs_diff",
                "status_label",
            ],
        ]
        .head(12)
        if not filtered_df.empty
        else pd.DataFrame()
    )
    if not maiores_diferencas_df.empty:
        maiores_diferencas_df = maiores_diferencas_df.assign(
            dt_movto=lambda frame: frame["dt_movto"].apply(
                lambda value: value.isoformat() if isinstance(value, date) else str(value)
            )
        )

    amostra_df = (
        filtered_df.head(20)[
            ["dt_movto", "cliente_norm", "atribuicao", "valor_do_vc", "montante_mi", "diff", "status_label"]
        ]
        if not filtered_df.empty
        else pd.DataFrame()
    )
    if not amostra_df.empty:
        amostra_df = amostra_df.assign(
            dt_movto=lambda frame: frame["dt_movto"].apply(
                lambda value: value.isoformat() if isinstance(value, date) else str(value)
            )
        )

    context = {
        "periodo": {"inicio": inicio.isoformat(), "fim": fim.isoformat()},
        "pergunta": question or "",
        "totais": {
            "registros_periodo": int(len(df)),
            "registros_contexto": int(len(filtered_df)),
            "aplicou_filtros": applied_filters,
        },
        "filtros_aplicados": filters_info,
        "status_por_periodo": _serialize_dataframe(status_summary_df.head(12)),
        "clientes_com_maior_diferenca": _serialize_dataframe(clientes_maiores_df.head(12)),
        "maiores_diferencas": _serialize_dataframe(maiores_diferencas_df),
        "amostra_registros": _serialize_dataframe(amostra_df),
    }
    payload = json.dumps(context, ensure_ascii=False)
    return payload if len(payload) <= 12000 else payload[:12000]


class ReconciliacaoService:
    """Camada de serviço responsável por orquestrar consultas e cálculos."""

    def __init__(self) -> None:
        self.databricks_config = load_databricks_config()
        if self.databricks_config is None:
            raise RuntimeError(
                "Configuração Databricks ausente. Defina DATABRICKS_SERVER_HOSTNAME, "
                "DATABRICKS_HTTP_PATH e DATABRICKS_ACCESS_TOKEN."
            )
        if databricks_sql is None:
            raise RuntimeError(
                "Pacote databricks-sql-connector não encontrado. Instale com "
                "`pip install databricks-sql-connector`."
            )
        self.azure_config = load_azure_openai_config()
        self.cache_ttl_seconds = int(os.environ.get("RECON_API_CACHE_TTL", "30"))
        self.cache_max_entries = int(os.environ.get("RECON_API_CACHE_MAX", "4"))
        self.response_max_rows = max(0, DEFAULT_MAX_ROWS)
        self.response_max_clients = max(0, DEFAULT_MAX_CLIENTES_META)
        self._period_cache: Dict[Tuple[str, str], Tuple[PeriodResult, float]] = {}
        self._pivot_cache: Optional[Tuple[pd.DataFrame, float]] = None
        self.bounds_min: Optional[date] = None
        self.bounds_max: Optional[date] = None
        self._refresh_bounds()

    @property
    def has_azure(self) -> bool:
        return self.azure_config is not None

    def _refresh_bounds(self) -> None:
        with databricks_sql.connect(**self.databricks_config.to_connection_kwargs()) as connection:
            with connection.cursor() as cursor:
                cursor.execute(BOUNDS_QUERY)
                result = cursor.fetchone()
        if not result or result[0] is None or result[1] is None:
            raise RuntimeError("Não foi possível determinar as datas mínima e máxima disponíveis.")
        self.bounds_min = pd.to_datetime(result[0]).date()
        self.bounds_max = pd.to_datetime(result[1]).date()

    def default_period(self) -> Tuple[date, date]:
        if not self.bounds_min or not self.bounds_max:
            self._refresh_bounds()
        today = date.today()
        latest_available = min(self.bounds_max, today)
        if latest_available < self.bounds_min:
            latest_available = self.bounds_max
        return latest_available, latest_available

    def _cache_enabled(self) -> bool:
        return self.cache_ttl_seconds > 0 and self.cache_max_entries != 0

    @staticmethod
    def _cache_key(inicio: date, fim: date) -> Tuple[str, str]:
        return inicio.isoformat(), fim.isoformat()

    def _cache_get(self, key: Tuple[str, str]) -> Optional[PeriodResult]:
        if not self._cache_enabled():
            return None
        entry = self._period_cache.get(key)
        if not entry:
            return None
        value, created_at = entry
        if time.time() - created_at > self.cache_ttl_seconds:
            self._period_cache.pop(key, None)
            return None
        return value

    def _cache_set(self, key: Tuple[str, str], value: PeriodResult) -> None:
        if not self._cache_enabled():
            return
        self._period_cache[key] = (value, time.time())
        if 0 < self.cache_max_entries < len(self._period_cache):
            oldest_key = min(self._period_cache.items(), key=lambda item: item[1][1])[0]
            self._period_cache.pop(oldest_key, None)

    def _fetch_periodo_df(self, inicio: date, fim: date, include_null_clientes: bool = False) -> pd.DataFrame:
        query = RESUMO_QUERY_EXPORT_DIFERENCAS if include_null_clientes else RESUMO_QUERY
        params = (inicio, fim, inicio, fim, inicio, fim)
        with databricks_sql.connect(**self.databricks_config.to_connection_kwargs()) as connection:
            with connection.cursor() as cursor:
                # Enviamos tipos date diretamente para garantir comparacao sem perdas de hora/fuso.
                cursor.execute(query, params)
                columns = [col[0] for col in cursor.description]  # type: ignore[attr-defined]
                rows = cursor.fetchall()
        df = pd.DataFrame.from_records(rows, columns=columns)
        if df.empty:
            return df
        df["dt_movto"] = pd.to_datetime(df["dt_movto"]).dt.date
        return df

    def _get_pivot_anos(self) -> pd.DataFrame:
        if self.cache_ttl_seconds > 0 and self._pivot_cache:
            cached_df, created_at = self._pivot_cache
            if time.time() - created_at <= self.cache_ttl_seconds:
                return cached_df
        with databricks_sql.connect(**self.databricks_config.to_connection_kwargs()) as connection:
            with connection.cursor() as cursor:
                cursor.execute(PIVOT_ANNUAL_QUERY)
                columns = [col[0] for col in cursor.description]  # type: ignore[attr-defined]
                rows = cursor.fetchall()
        df = pd.DataFrame.from_records(rows, columns=columns)
        if df.empty:
            formatted = pd.DataFrame(columns=["Ano", "Valor ZVC (A)", "Valor Razao (B)", "Diferença (A + B)"])
        else:
            formatted = df.rename(
                columns={
                    "ANO": "Ano",
                    "ZVC_EXTRATO": "Valor ZVC (A)",
                    "RAZAO": "Valor Razao (B)",
                    "DIFERENCA": "Diferença (A + B)",
                }
            ).copy()
            formatted["Ano"] = formatted["Ano"].apply(
                lambda value: str(int(value)) if pd.notna(value) else "Sem ano"
            )
            for column in ["Valor ZVC (A)", "Valor Razao (B)", "Diferença (A + B)"]:
                formatted[column] = pd.to_numeric(formatted[column], errors="coerce").fillna(0.0)
        if self.cache_ttl_seconds > 0:
            self._pivot_cache = (formatted, time.time())
        else:
            self._pivot_cache = None
        return formatted

    def _compute_period_result(self, inicio: date, fim: date) -> PeriodResult:
        df = self._fetch_periodo_df(inicio, fim)
        if df.empty:
            empty = pd.DataFrame()
            return PeriodResult(
                periodo_df=empty,
                diferenca_df=empty,
                status_summary=empty,
                resumo_por_dia=empty,
                clientes_periodo_df=empty,
                resumo_tp_tran_vc=empty,
                resumo_total=empty,
            )
        df_prepared = _prepare_resumo_df(df)
        diferenca_df = df_prepared[df_prepared["status"] != "CONCILIADO"].copy()
        status_summary = _compute_status_summary(df_prepared)
        resumo_por_dia = _compute_resumo_por_dia(df_prepared)
        clientes_periodo_df = _compute_clientes_periodo(df_prepared)
        resumo_tp_tran_vc = _compute_resumo_tp_tran_vc(diferenca_df)
        resumo_total = _compute_resumo_total(df_prepared)
        return PeriodResult(
            periodo_df=df_prepared,
            diferenca_df=diferenca_df,
            status_summary=status_summary,
            resumo_por_dia=resumo_por_dia,
            clientes_periodo_df=clientes_periodo_df,
            resumo_tp_tran_vc=resumo_tp_tran_vc,
            resumo_total=resumo_total,
        )

    def _compute_diferencas_export(self, inicio: date, fim: date) -> pd.DataFrame:
        df = self._fetch_periodo_df(inicio, fim, include_null_clientes=True)
        if df.empty:
            return df
        df_prepared = _prepare_resumo_df(df)
        return df_prepared[df_prepared["status"] != "CONCILIADO"].copy()

    def _get_period_result(self, inicio: date, fim: date) -> PeriodResult:
        inicio, fim = sorted([inicio, fim])
        key = self._cache_key(inicio, fim)
        cached = self._cache_get(key)
        if cached is not None:
            return cached
        result = self._compute_period_result(inicio, fim)
        self._cache_set(key, result)
        return result

    def _serialize_with_limit(self, df: pd.DataFrame, limit: int) -> Tuple[List[Dict[str, Any]], int]:
        total = len(df) if df is not None else 0
        if limit > 0 and total > limit:
            df = df.head(limit)
        return _serialize_dataframe(df), total

    def _cliente_metadata(self, df: pd.DataFrame, limit: int) -> Tuple[List[Dict[str, Any]], int]:
        if df.empty:
            return [], 0
        df = df.copy()
        df["cliente_norm"] = df["cliente_norm"].astype(str)
        df["dt_movto"] = pd.to_datetime(df["dt_movto"]).dt.date
        agg = (
            df.groupby("cliente_norm")
            .agg(
                bounds_inicio=("dt_movto", "min"),
                bounds_fim=("dt_movto", "max"),
                total_abs_diff=("abs_diff", "sum"),
            )
            .reset_index()
        )
        agg["default_fim"] = agg.apply(
            lambda row: min(row["bounds_inicio"] + timedelta(days=MAX_CLIENTE_RANGE_DAYS), row["bounds_fim"]),
            axis=1,
        )
        agg = agg.sort_values("total_abs_diff", ascending=False)
        total_clientes = len(agg)
        if limit > 0 and total_clientes > limit:
            agg = agg.head(limit)
        clientes_meta: List[Dict[str, Any]] = []
        for _, row in agg.iterrows():
            clientes_meta.append(
                {
                    "cliente": row["cliente_norm"],
                    "bounds_inicio": row["bounds_inicio"].isoformat(),
                    "bounds_fim": row["bounds_fim"].isoformat(),
                    "default_inicio": row["bounds_inicio"].isoformat(),
                    "default_fim": row["default_fim"].isoformat(),
                    "total_abs_diff": float(row["total_abs_diff"]),
                }
            )
        return clientes_meta, total_clientes

    def period_summary(self, inicio: date, fim: date) -> Dict[str, Any]:
        inicio, fim = sorted([inicio, fim])
        result = self._get_period_result(inicio, fim)
        pivot_df = self._get_pivot_anos()
        clientes_meta, total_clientes = self._cliente_metadata(result.diferenca_df, self.response_max_clients)
        clientes_periodo_serialized, clientes_periodo_total = self._serialize_with_limit(
            result.clientes_periodo_df, self.response_max_rows
        )
        diferencas_serialized, diferencas_total = self._serialize_with_limit(
            result.diferenca_df, self.response_max_rows
        )
        default_inicio, default_fim = self.default_period()
        chat_context = build_chat_context(inicio, fim, result)
        return {
            "fonte_dados": "Databricks SQL",
            "use_databricks": True,
            "has_azure": self.has_azure,
            "periodo": {"inicio": inicio.isoformat(), "fim": fim.isoformat()},
            "inicio": inicio.isoformat(),
            "fim": fim.isoformat(),
            "limites": {
                "min": self.bounds_min.isoformat() if self.bounds_min else None,
                "max": self.bounds_max.isoformat() if self.bounds_max else None,
            },
            "defaults": {"inicio": default_inicio.isoformat(), "fim": default_fim.isoformat()},
            "status_summary": _serialize_dataframe(result.status_summary),
            "resumo_por_dia": _serialize_dataframe(result.resumo_por_dia),
            "clientes_periodo": clientes_periodo_serialized,
            "clientes_periodo_total": clientes_periodo_total,
            "resumo_total": _serialize_dataframe(result.resumo_total),
            "resumo_tp_tran_vc": _serialize_dataframe(result.resumo_tp_tran_vc),
            "diferencas": diferencas_serialized,
            "diferencas_total": diferencas_total,
            "pivot_anos": _serialize_dataframe(pivot_df),
            "clientes": clientes_meta,
            "clientes_total": total_clientes,
            "chat_context": chat_context,
            "cache": {
                "ttl_seconds": self.cache_ttl_seconds,
                "max_entries": self.cache_max_entries,
                "response_max_rows": self.response_max_rows,
                "response_max_clientes": self.response_max_clients,
            },
        }

    def cliente_diferencas(self, inicio: date, fim: date, cliente: str) -> Dict[str, Any]:
        result = self._get_period_result(inicio, fim)
        df = result.diferenca_df
        if df.empty:
            return {"diferencas": [], "selecao": []}
        dados_cliente = df[df["cliente_norm"].astype(str) == str(cliente)]
        if dados_cliente.empty:
            return {"diferencas": [], "selecao": []}
        diferenca_display = (
            dados_cliente[
                [
                    "dt_movto",
                    "cliente_norm",
                    "atribuicao",
                    "status_label",
                    "valor_do_vc",
                    "montante_mi",
                    "diff",
                    "abs_diff",
                ]
            ]
            .rename(
                columns={
                    "dt_movto": "Data",
                    "cliente_norm": "Cliente",
                    "atribuicao": "Atribuição",
                    "status_label": "Status",
                    "valor_do_vc": "Valor VC (A)",
                    "montante_mi": "Montante MI (B)",
                    "diff": "diff (A + B)",
                    "abs_diff": "|diff|",
                }
            )
            .sort_values("|diff|", ascending=False)
        )
        diferenca_display["Data"] = diferenca_display["Data"].apply(lambda d: d.strftime("%Y-%m-%d"))
        selecao_df = dados_cliente[
            ["dt_movto", "cliente_norm", "atribuicao", "valor_do_vc", "montante_mi", "diff", "abs_diff"]
        ].copy()
        selecao_df["label"] = selecao_df.apply(
            lambda row: (
                f"{row['dt_movto'].strftime('%Y-%m-%d')} - {row['cliente_norm']} - {row['atribuicao']} "
                f"(|diff|={format_currency(row['abs_diff'])})"
            ),
            axis=1,
        )
        return {
            "diferencas": _serialize_dataframe(diferenca_display),
            "selecao": _serialize_dataframe(selecao_df),
        }

    def detalhes_atribuicao(
        self,
        cliente: str,
        atribuicao: str,
        inicio: date,
        fim: date,
    ) -> Dict[str, Any]:
        atribuicao_param = atribuicao.item() if hasattr(atribuicao, "item") else atribuicao
        view_queries = {"A": VW_A_DETAIL_QUERY, "B": VW_B_DETAIL_QUERY}
        detalhes: Dict[str, Any] = {}
        soma_a = 0.0
        soma_b = 0.0
        for view, query in view_queries.items():
            with databricks_sql.connect(**self.databricks_config.to_connection_kwargs()) as connection:
                with connection.cursor() as cursor:
                    cursor.execute(query, (cliente, atribuicao_param))
                    columns = [col[0] for col in cursor.description]  # type: ignore[attr-defined]
                    rows = cursor.fetchall()
            df = pd.DataFrame.from_records(rows, columns=columns)
            if df.empty:
                detalhes[f"detalhes_{view.lower()}"] = []
                continue
            if "DT_MOVTO" in df.columns:
                df_dates = pd.to_datetime(df["DT_MOVTO"]).dt.date
            elif "DATA_DOCUMENTO" in df.columns:
                df_dates = pd.to_datetime(df["DATA_DOCUMENTO"]).dt.date
            else:
                df_dates = None
            if df_dates is not None:
                mask = (df_dates >= min(inicio, fim)) & (df_dates <= max(inicio, fim))
                df = df.loc[mask].reset_index(drop=True)
            detalhes[f"detalhes_{view.lower()}"] = _serialize_dataframe(df)
            if view == "A":
                soma_a = pd.to_numeric(df.get("VALOR_DO_VC"), errors="coerce").fillna(0).sum()
            else:
                soma_b = pd.to_numeric(df.get("MONTANTE_MI"), errors="coerce").fillna(0).sum()
        detalhes["totais"] = {
            "valor_vc": format_currency(soma_a),
            "montante_mi": format_currency(soma_b),
            "diff": format_currency(soma_a + soma_b),
        }
        return detalhes

    async def chat(
        self,
        inicio: date,
        fim: date,
        history: List[Dict[str, str]],
        question: str,
    ) -> str:
        if not self.azure_config:
            raise RuntimeError("Azure OpenAI não configurado.")
        result = self._get_period_result(inicio, fim)
        context_text = build_chat_context(inicio, fim, result, question)
        system_prompt = (
            "Você é uma assistente especializada em conciliação financeira de extratos VC x Razão. "
            "Responda em português do Brasil, cite números relevantes e explique os principais pontos. "
            "Use o contexto analítico em JSON fornecido, respeitando os filtros detectados (campo 'filtros_aplicados') "
            "e o indicador 'totais.aplicou_filtros'. Caso nenhum dado seja encontrado para os filtros, informe isso ao usuário. "
            "Não invente informações fora do contexto.\n\n"
            f"Contexto analítico (JSON):\n{context_text}"
        )
        messages = [{"role": "system", "content": system_prompt}, *history, {"role": "user", "content": question}]
        return await call_azure_openai_async(messages, self.azure_config)

    def period_export(self, inicio: date, fim: date, tabela: str) -> Tuple[bytes, str]:
        result = self._get_period_result(inicio, fim)
        tabela = tabela.lower()
        mapping = {
            "status_summary": result.status_summary,
            "resumo_por_dia": result.resumo_por_dia,
            "resumo_total": result.resumo_total,
        }
        if tabela == "diferencas":
            df = self._compute_diferencas_export(inicio, fim)
        elif tabela == "clientes_periodo":
            df = _compute_clientes_periodo_nao_conciliado(result.periodo_df)
        else:
            df = mapping.get(tabela)
        if df is None:
            raise ValueError("Tabela para exportação não suportada.")
        csv_bytes = _dataframe_to_csv_bytes(df)
        filename_tabela = "clientes_periodo_nao_conciliado" if tabela == "clientes_periodo" else tabela
        filename = f"{filename_tabela}_{inicio.strftime('%Y%m%d')}_{fim.strftime('%Y%m%d')}.csv"
        return csv_bytes, filename

    def cliente_export(self, inicio: date, fim: date, cliente: str) -> Tuple[bytes, str]:
        data = self.cliente_diferencas(inicio, fim, cliente)
        diferencas = data.get("diferencas") or []
        if not diferencas:
            return b"", f"diferencas_{cliente}_{inicio.strftime('%Y%m%d')}_{fim.strftime('%Y%m%d')}.csv"
        df = pd.DataFrame(diferencas)
        csv_bytes = _dataframe_to_csv_bytes(df)
        filename = f"diferencas_{cliente}_{inicio.strftime('%Y%m%d')}_{fim.strftime('%Y%m%d')}.csv"
        return csv_bytes, filename

    def detalhes_export(
        self,
        inicio: date,
        fim: date,
        cliente: str,
        atribuicao: str,
        view: str,
    ) -> Tuple[bytes, str]:
        detalhes = self.detalhes_atribuicao(cliente, atribuicao, inicio, fim)
        key = f"detalhes_{view.lower()}"
        registros = detalhes.get(key) or []
        if not registros:
            return b"", f"diferencas_{cliente}_{view.upper()}_{inicio.strftime('%Y%m%d')}_{fim.strftime('%Y%m%d')}.csv"
        df = pd.DataFrame(registros)
        csv_bytes = _dataframe_to_csv_bytes(df)
        filename = f"diferencas_{cliente}_{view.upper()}_{inicio.strftime('%Y%m%d')}_{fim.strftime('%Y%m%d')}.csv"
        return csv_bytes, filename

    def _fetch_period_detail_query(self, query: str, inicio: date, fim: date) -> pd.DataFrame:
        placeholders = query.count("?")
        if placeholders == 2:
            params: Tuple[Any, ...] = (inicio, fim)
        elif placeholders == 4:
            params = (inicio, fim, inicio, fim)
        elif placeholders == 6:
            params = (inicio, fim, inicio, fim, inicio, fim)
        else:
            params = (inicio, fim)
        with databricks_sql.connect(**self.databricks_config.to_connection_kwargs()) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, params)
                description = cursor.description  # type: ignore[attr-defined]
                rows = cursor.fetchall()
        columns = [col[0] for col in description] if description else []
        if not columns:
            return pd.DataFrame()
        return pd.DataFrame.from_records(rows, columns=columns)

    def period_detalhes_export(self, inicio: date, fim: date) -> Tuple[bytes, str]:
        inicio, fim = sorted([inicio, fim])
        result = self._get_period_result(inicio, fim)
        flag_lookup = _build_flag_lookup(result.periodo_df)
        queries = {"A": VW_A_PERIOD_EXPORT_QUERY, "B": VW_B_PERIOD_EXPORT_QUERY}
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w", zipfile.ZIP_DEFLATED) as zip_file:
            for view, query in queries.items():
                df = self._fetch_period_detail_query(query, inicio, fim)
                df = _append_flag_column(df, flag_lookup)
                if df.empty and list(df.columns):
                    header_stream = io.StringIO()
                    pd.DataFrame(columns=df.columns).to_csv(header_stream, index=False)
                    csv_bytes = header_stream.getvalue().encode("utf-8")
                else:
                    csv_bytes = _dataframe_to_csv_bytes(df)
                csv_name = f"detalhes_{view}_{inicio.strftime('%Y%m%d')}_{fim.strftime('%Y%m%d')}.csv"
                zip_file.writestr(csv_name, csv_bytes)
        filename = f"detalhes_completos_{inicio.strftime('%Y%m%d')}_{fim.strftime('%Y%m%d')}.zip"
        zip_buffer.seek(0)
        return zip_buffer.getvalue(), filename
