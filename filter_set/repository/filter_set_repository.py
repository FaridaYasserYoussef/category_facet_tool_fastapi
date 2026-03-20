
import pyarrow.parquet as pq
import pyarrow.compute as pc
from elasticsearch import Elasticsearch
from typing import Dict, Any, List, Optional
from fastapi import FastAPI, UploadFile, File, Body
import os
from tqdm import tqdm
from filter_set.repository.utils import *
import json
from elasticsearch.helpers import bulk
from pathlib import Path

from dotenv import load_dotenv
load_dotenv()

es = Elasticsearch(
    os.getenv("ES_LINK"),
    api_key=os.getenv("ES_API_KEY"), request_timeout=60, max_retries=3, retry_on_timeout=True)

def fetch_items_from_parquet_cat(path, category_id, show_progress=True):
    pf = pq.ParquetFile(path)
    results = []

    cols = ["sku", "name", "category_id", "category_name",  'url']

    for rg in tqdm(range(pf.num_row_groups), desc="Scanning parquet"):
        table = pf.read_row_group(rg, columns=cols)

        mask = pc.equal(table["category_id"], category_id)
        filtered = table.filter(mask)

        if len(filtered):
            results.append(filtered)

    # ✅ moved OUTSIDE the loop
    if not results:
        return [], [], [], ""

    table = results[0]
    skus = table["sku"].to_pylist()
    p_names = table["name"].to_pylist()
    category_name = table["category_name"].to_pylist()[0]
    urls = table["url"].to_pylist()
    clean_skus = []
    clean_names = []
    clean_urls = []
    specs = []

    for sku, name, url in tqdm(zip(skus, p_names, urls),
                               total=len(skus),
                               desc="Extracting specs"):
        

        

        clean_skus.append(sku)
        clean_names.append(name)
        clean_urls.append(url)
    

    base_dir = Path(__file__).resolve().parent
    specs_path = base_dir.parent.parent / f"specs_files/specs_new_{category_id}.jsonl"
    specs = []
    with open(specs_path, "r", encoding="utf-8") as f:
            for line in f:
                specs.append(json.loads(line))
    return specs, clean_skus, clean_names, category_name, clean_urls




# def fetch_items_from_parquet_cat(path, category_id, show_progress=True):
#     pf = pq.ParquetFile(path)
#     results = []

#     cols = ["sku", "name", "description", "category_id", "category_name",  'url']

#     for rg in tqdm(range(pf.num_row_groups), desc="Scanning parquet"):
#         table = pf.read_row_group(rg, columns=cols)

#         mask = pc.equal(table["category_id"], category_id)
#         filtered = table.filter(mask)

#         if len(filtered):
#             results.append(filtered)

#     # ✅ moved OUTSIDE the loop
#     if not results:
#         return [], [], [], ""

#     table = results[0]
#     skus = table["sku"].to_pylist()
#     p_names = table["name"].to_pylist()
#     p_descriptions = table["description"].to_pylist()
#     category_name = table["category_name"].to_pylist()[0]
#     urls = table["url"].to_pylist()
#     clean_skus = []
#     clean_names = []
#     clean_urls = []
#     specs = []

#     for sku, name, desc, url in tqdm(zip(skus, p_names, p_descriptions, urls),
#                                total=len(skus),
#                                desc="Extracting specs"):
#         if not desc or not str(desc).strip():
#             continue

#         kv = extract_kv_pairs(desc)
#         if not kv:
#             continue

#         clean_skus.append(sku)
#         clean_names.append(name)
#         specs.append(kv)
#         clean_urls.append(url)

#     return specs, clean_skus, clean_names, category_name, clean_urls




def get_metadata_keys_for_category(category_id: str):
    response = es.search(
        index="products_index_new_basic",
        size=1,   # only one document
        _source=["metadata"],
        query={
            "term": {
                "category_id": category_id
            }
        }
    )

    hits = response["hits"]["hits"]

    if not hits:
        return []

    metadata = hits[0]["_source"].get("metadata", {})
    return list(metadata.keys())



# def get_metadata_keys_for_category(index_name):
#     mapping = es.indices.get_mapping(index=index_name)

#     props = mapping[index_name]["mappings"]["properties"]["metadata"]["properties"]

#     return list(props.keys())


def get_facet_counts(index_name,filters: dict = Body(default={})):

    keys = filters.pop("__facet_keys__", None)
    if not keys:
        return {}

    out: Dict[str, Dict[str, int]] = {}

    for key in keys:
        key = key.rstrip(".")
        clauses = build_filter_clauses(filters, exclude_key=key)
        query = {"bool": {"filter": clauses}} if clauses else {"match_all": {}}
        
    


        # Use a terms agg to get counts for that facet under the other filters
        res = es.search(
            index=index_name,
            size=0,
            query=query,
            aggs={
                "vals": {
                    "terms": {
                        "field": f"metadata.{key}",
                        "size": 2000
                    }
                }
            }
        )

        buckets = res.get("aggregations", {}).get("vals", {}).get("buckets", [])
        out[key] = {b["key"]: b["doc_count"] for b in buckets if b["key"] != "__NULL__"}

    return out



def search_rep(filters, index_name, page, page_size, category_id, facet_keys):
    if page < 1:
            page = 1
    if page_size < 1:
        page_size = 10
    if page_size > 100:
        page_size = 100

    from_ = (page - 1) * page_size
    filters["category_id"] = category_id
    clauses = build_filter_clauses(filters)
    query = {"bool": {"filter": clauses}} if clauses else {"match_all": {}}

    res = es.search(
        index=index_name,
        query=query,
        from_=from_,
        size=page_size
    )

    hits = res.get("hits", {}).get("hits", [])
    total = res.get("hits", {}).get("total", {})
    total_value = total.get("value", 0) if isinstance(total, dict) else int(total or 0)

    items = []
    for h in hits:
        src = h.get("_source", {})
        sku = src.get("sku")
        items.append({
            "sku": sku,
            "p_name": src.get("p_name"),
            "url": src.get("page_url")
        })
    
    filters["__facet_keys__"] = facet_keys
    counts = get_facet_counts(index_name,filters)
    return counts, items, page, page_size, total_value




@run_in_thread
def es_indexing_setup_basic_sync(file_path: str, category_id: str, index_name: str):
    """Synchronous version - will be run in thread"""
    return es_indexing_setup_basic(file_path, category_id, index_name)


def index_products(es_client, index_name, products, category_id):
    actions = []
    for p in products:
        actions.append({
            "_index": index_name,
            "_id": str(p.get("sku")) if p.get("sku") is not None else None,
            "_source": {
                "sku": str(p.get("sku")) if p.get("sku") is not None else None,
                "category_id": str(category_id),
                "page_url": str(p.get("page_url")) if p.get("page_url") is not None else "https://www.zillionparts.com",
                "p_name": p.get("p_name"),
                # "metadata": _normalize_metadata(p.get("metadata", {})),
                "metadata": p.get("metadata", {})

            }
        })
    actions = [a for a in actions if a.get("_id") is not None]
    if actions:
        bulk(es_client, actions)
        es_client.indices.refresh(index=index_name)




def es_indexing_setup_basic(file_path: str, category_id: str, index_name: str):


    products = []
    with open(file_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            products.append(json.loads(line))

    mapping = {
        "settings": {
            "number_of_shards": 1,
            "number_of_replicas": 0
        },
        "mappings": {
            "dynamic": False,
            "dynamic_templates": [
                        {
                            "meta_as_keyword": {
                                "path_match": "metadata.*",
                                "match_mapping_type": "string",
                                "mapping": {
                                    "type": "keyword",
                                    "ignore_above": 512,
                                    # "null_value": "__NULL__"
                                }
                            }
                        }
                    ],
            "properties": {
                "sku": {"type": "keyword"},
                "category_id": {"type": "keyword"},
                "p_name": {"type": "text"},
                "page_url": {"type": "text"},
                "metadata": {
                    "type": "object",
                    "dynamic": True,
                    
                }
            }
        }
    }

    if not es.indices.exists(index=index_name):
        es.indices.create(index=index_name, body=mapping)

    index_products(es, index_name, products, category_id)
    return {"indexed": len(products), "index": index_name}

