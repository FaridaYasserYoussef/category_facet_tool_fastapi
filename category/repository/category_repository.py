from elasticsearch import Elasticsearch
import os


from dotenv import load_dotenv
load_dotenv()
from category.model.category_model import Category
from category.repository.utils import *
es = Elasticsearch(
    os.getenv("ES_LINK"),
    api_key=os.getenv("ES_API_KEY"), request_timeout=60, max_retries=3, retry_on_timeout=True)


from pathlib import Path
import csv

BASE_DIR = Path(__file__).resolve().parent  # current file directory
CSV_PATH = BASE_DIR.parent.parent / "category_id_to_path_table.csv"  # go 2 levels up



def search_csv(search_value, cat_col, paths_col):
    value = None  
    with open(CSV_PATH, newline='', encoding='utf-8') as csvfile:
        reader = csv.DictReader(csvfile)
        
        for row in reader:

            if search_value == int(row[cat_col]):
                value = row[paths_col]
                return value
    return value

def get_possible_categories():
    available_cats = set([f.split(".")[0].split("=")[1] for f in os.listdir("partitioned_parquet_files") if f.endswith(".parquet")])
    response = es.search(
        index="zp_latest",
        size=0,
        aggs={
            "categories": {
                "terms": {
                    "field": "category_id.keyword",
                    "size": 10000
                },
                "aggs": {
                    "sku_count": {
                        "filter": {
                            "exists": {
                                "field": "sku"
                            }
                        }
                    }
                }
            }
        }
    )

   
    results = []
    for bucket in response["aggregations"]["categories"]["buckets"]:
        cat_name = search_csv(int(bucket["key"]), "cat_ids", "paths")
        if cat_name is not None:
            cat_name = cat_name.split("/")[-1]
        else:
            continue

        if str(bucket["key"]) in available_cats:
            results.append(Category(category_id= bucket["key"], no_of_skus=int(bucket["sku_count"]["doc_count"]), category_name = cat_name, is_processed= category_exists(str(bucket["key"]))))

    return results



