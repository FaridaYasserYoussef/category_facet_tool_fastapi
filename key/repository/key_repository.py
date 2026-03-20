
import pyarrow.parquet as pq
import pyarrow.compute as pc
from tqdm import tqdm

from key.repository.utils import extract_kv_pairs
def fetch_items_from_parquet(path, category_id, show_progress=True):
    pf = pq.ParquetFile(path)
    results = []

    cols = ["sku", "name", "description", "category_id", "category_name",  'url']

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
    p_descriptions = table["description"].to_pylist()
    category_name = table["category_name"].to_pylist()[0]
    urls = table["url"].to_pylist()
    clean_skus = []
    clean_names = []
    clean_urls = []
    specs = []

    for sku, name, desc, url in tqdm(zip(skus, p_names, p_descriptions, urls),
                               total=len(skus),
                               desc="Extracting specs"):
        if not desc or not str(desc).strip():
            continue

        kv = extract_kv_pairs(desc)
        if not kv:
            continue

        clean_skus.append(sku)
        clean_names.append(name)
        specs.append(kv)
        clean_urls.append(url)

    return specs, clean_skus, clean_names, category_name, clean_urls 



# def fetch_items_from_parquet_no_specs(path, category_id, show_progress=True):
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