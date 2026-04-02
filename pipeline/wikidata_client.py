"""
Wikidata API 客户端：实体搜索 + 属性查询
"""
import httpx
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

WIKIDATA_API = "https://www.wikidata.org/w/api.php"

_client: httpx.Client | None = None


def _get_client() -> httpx.Client:
    global _client
    if _client is None:
        _client = httpx.Client(
            headers={"User-Agent": "AniLedger/1.0 (anime metadata pipeline)"},
            timeout=30.0,
        )
    return _client


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((httpx.HTTPError, httpx.TimeoutException)),
)
def search_entities(keyword: str, lang: str = "en", limit: int = 5) -> list[dict]:
    """
    按名字搜索 Wikidata 实体，返回候选列表。
    """
    resp = _get_client().get(WIKIDATA_API, params={
        "action": "wbsearchentities",
        "search": keyword,
        "language": lang,
        "uselang": lang,
        "limit": limit,
        "format": "json",
    })
    resp.raise_for_status()
    results = resp.json().get("search", [])
    return [
        {
            "id": r["id"],
            "label": r.get("label", ""),
            "description": r.get("description", ""),
        }
        for r in results
    ]


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((httpx.HTTPError, httpx.TimeoutException)),
)
def get_entity_claims(qid: str) -> dict:
    """
    获取实体的 claims 和 labels。
    返回 {id, label_en, label_ja, claims: {P号: [值, ...]}}
    """
    resp = _get_client().get(WIKIDATA_API, params={
        "action": "wbgetentities",
        "ids": qid,
        "props": "claims|labels",
        "languages": "en|ja",
        "format": "json",
    })
    resp.raise_for_status()
    entity = resp.json()["entities"].get(qid, {})

    labels = entity.get("labels", {})
    label_en = labels.get("en", {}).get("value", "")
    label_ja = labels.get("ja", {}).get("value", "")

    claims = entity.get("claims", {})
    simplified = {}
    for prop, statements in claims.items():
        values = []
        for s in statements:
            datavalue = s.get("mainsnak", {}).get("datavalue", {})
            dv_type = datavalue.get("type", "")
            val = datavalue.get("value")

            if dv_type == "string":
                values.append(val)
            elif dv_type == "wikibase-entityid":
                values.append(val["id"])
            elif dv_type == "time":
                values.append(val.get("time", ""))
        simplified[prop] = values

    return {
        "id": qid,
        "label_en": label_en,
        "label_ja": label_ja,
        "claims": simplified,
    }


SPARQL_ENDPOINT = "https://query.wikidata.org/sparql"


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((httpx.HTTPError, httpx.TimeoutException)),
)
def batch_match_by_mal_id(mal_ids: list[int]) -> dict[int, dict]:
    """
    批量通过 SPARQL 查询 P4086 (MAL ID) 做精确匹配。
    每次最多查 200 个 ID，避免 SPARQL 超时。
    返回 {mal_id: {wd_id, label_en, label_ja}}
    """
    result: dict[int, dict] = {}
    for i in range(0, len(mal_ids), 200):
        batch = mal_ids[i:i + 200]
        values = " ".join(f'"{mid}"' for mid in batch)
        query = f"""
        SELECT ?item ?itemLabel ?malId ?itemLabelJa WHERE {{
          VALUES ?malId {{ {values} }}
          ?item wdt:P4086 ?malId .
          SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en" }}
          OPTIONAL {{
            ?item rdfs:label ?itemLabelJa .
            FILTER(LANG(?itemLabelJa) = "ja")
          }}
        }}
        """
        resp = _get_client().get(SPARQL_ENDPOINT, params={
            "query": query,
            "format": "json",
        })
        resp.raise_for_status()
        for row in resp.json()["results"]["bindings"]:
            mid = int(row["malId"]["value"])
            qid = row["item"]["value"].split("/")[-1]
            label_en = row.get("itemLabel", {}).get("value", "")
            label_ja = row.get("itemLabelJa", {}).get("value", "")
            # 去重：一个 mal_id 只保留第一个匹配的 wd_id
            if mid not in result:
                result[mid] = {
                    "wd_id": qid,
                    "label_en": label_en,
                    "label_ja": label_ja,
                }
        logger.info("SPARQL batch {}-{}: {} exact matches",
                     i + 1, min(i + 200, len(mal_ids)), len(result))
    return result


def get_mal_id_from_claims(claims: dict) -> str | None:
    """从 claims 中提取 P4086 (MyAnimeList ID)"""
    mal_ids = claims.get("P4086", [])
    return mal_ids[0] if mal_ids else None


def get_start_year_from_claims(claims: dict) -> int | None:
    """从 claims 中提取起始年份 (P580 start time)"""
    times = claims.get("P580", [])
    if times:
        # format: "+2020-01-01T00:00:00Z"
        try:
            return int(times[0][1:5])
        except (ValueError, IndexError):
            pass
    return None
