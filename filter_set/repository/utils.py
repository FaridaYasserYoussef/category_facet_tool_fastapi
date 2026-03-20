from lxml import html
from typing import Dict, Any, List, Optional
from concurrent.futures import ThreadPoolExecutor
import functools
import asyncio




thread_pool = ThreadPoolExecutor(max_workers=4)
def run_in_thread(func):
    """Decorator to run CPU-intensive functions in thread pool"""
    @functools.wraps(func)
    async def wrapper(*args, **kwargs):
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(thread_pool, functools.partial(func, *args, **kwargs))
    return wrapper



def extract_kv_pairs(html_text):
    if not html_text or not str(html_text).strip():
        return {}

    tree = html.fromstring(html_text)
    kv = {}

    tables = tree.xpath("//table")
    for table in tables:
        rows = table.xpath(".//tr")
        for r in rows:
            cells = r.xpath(".//td")
            if len(cells) == 2:
                key = cells[0].text_content().strip()
                val = cells[1].text_content().strip()
                if key and val and key.lower() != "unit":
                    kv[key] = val

    return kv






def build_filter_clauses(filters: dict, exclude_key: Optional[str] = None) -> List[dict]:
    """
    Build ES filter clauses from:
      filters = { "Color": ["Red","Blue"], "Trademark": ["JDY"] }
    AND across keys, OR within a key (terms).
    """
    clauses: List[dict] = []
    if not filters:
        return clauses

    for k, v in filters.items():
        # NEVER exclude category_id
        if k != "category_id" and exclude_key is not None and k == exclude_key:
            continue

        # category_id → top-level keyword field
        if k == "category_id":
            if isinstance(v, list):
                clauses.append({"terms": {"category_id": v}})
            else:
                clauses.append({"term": {"category_id": v}})
            continue

        # regular facet fields → metadata.*
        field = f"metadata.{k}"

        # multi-select facet: list -> terms
        if isinstance(v, list):
            vals = _clean_list(v)
            if vals:
                clauses.append({"terms": {field: vals}})
        else:
            # backward-safe: if UI sends a single value
            if v is None:
                continue
            if isinstance(v, str) and v.strip() == "":
                continue
            clauses.append({"term": {field: v}})

    return clauses



def _clean_list(vals: Any) -> List[Any]:
    """Keep only non-empty values (strings with non-whitespace, or non-null non-strings)."""
    out = []
    if not isinstance(vals, list):
        return out
    for x in vals:
        if x is None:
            continue
        if isinstance(x, str):
            if x.strip() == "":
                continue
            out.append(x)
        else:
            out.append(x)
    return out