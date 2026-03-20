import os
from pathlib import Path
import asyncio
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor
import functools
from filter_set.repository.filter_set_repository import fetch_items_from_parquet_cat
from collections import Counter, defaultdict
import pandas as pd
from openai import OpenAI
import json
from json_repair import repair_json
import asyncio

from dotenv import load_dotenv
load_dotenv()
client = OpenAI(api_key= os.getenv("OPENAI_API_KEY"))

# Add this at the top of your file with other globals
thread_pool = ThreadPoolExecutor(max_workers=4)
def run_in_thread(func):
    """Decorator to run CPU-intensive functions in thread pool"""
    @functools.wraps(func)
    async def wrapper(*args, **kwargs):
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(thread_pool, functools.partial(func, *args, **kwargs))
    return wrapper

@run_in_thread
def fetch_items_sync(path, category_id, show_progress=True):
    """Synchronous version - will be run in thread"""
    return fetch_items_from_parquet_cat(path, category_id, show_progress)

@run_in_thread
def build_spec_summary_sync(specs):
    """Synchronous version - will be run in thread"""
    return build_spec_summary_dataframe_cat(specs)


@run_in_thread
def smart_mapper_loop_sync(Mapping_Table, specs):
    """Synchronous version - will be run in thread"""
    return Smart_Mapper_Loop(Mapping_Table, specs)

def category_exists(cat_id):
    base_dir = Path(__file__).resolve().parent
    folder_path = base_dir.parent.parent / "processed_categories"
    list_of_cats = [f.split(".")[0].split("_")[-1] for f in os.listdir(str(folder_path)) if f.endswith("jsonl")]
    if str(cat_id) in set(list_of_cats):
        return True
    else:
        return False
    


def build_spec_summary_dataframe_cat(specs_list):
    key_freq = Counter()
    values_per_key = defaultdict(set)

    for spec in specs_list:
        if isinstance(spec, dict):
            # count how many times each key appears
            key_freq.update(spec.keys())

            # collect unique values per key
            for k, v in spec.items():
                if isinstance(v, list):
                    values_per_key[k].update(v)
                else:
                    values_per_key[k].add(v)

    # build dataframe rows
    rows = []
    for key in key_freq:
        unique_value_count = len(values_per_key[key])
        rows.append({
            "spec_key": key,
            "key_frequency": key_freq[key],
            "unique_value_count": unique_value_count,
            
        })

    # create dataframe and sort by key frequency descending
    df = pd.DataFrame(rows).sort_values(
        by="key_frequency",
        ascending=False
    ).reset_index(drop=True)

    return df



def generate_final_json(specs_list, selected_keys):
    final_json = {}

    for key in selected_keys:

        # take ALL unique values (order preserved as in Counter)
        top_values, _ = top_k_values_for_key_from_specs(specs_list, key, k=20)

        final_json[key] = top_values

    return final_json



def top_k_values_for_key_from_specs(
    specs: list[dict],
    target_key: str,
    k: int = 20
):
    

    counter = Counter()

    for sku_specs in specs:
        if not isinstance(sku_specs, dict):
            continue

        for key, value in sku_specs.items():
            if key == target_key:
                if value is not None and str(value).strip() != "":
                    counter[value] += 1

    # return top-k as list of dicts (easy to convert to DataFrame)
    values_freq= [
        {"spec_value": val, "frequency": freq}
        for val, freq in counter.most_common(k)
    ]
    top_values= [item["spec_value"] for item in values_freq]
    # print("key is ", target_key)
    # print("values_freq is ", values_freq)
    # print("top_values is ", top_values)
    return top_values,values_freq



async def Get_Mapping_Table_async(final_values_json):
    Mapping_Table = {}
    it = 0
    ot = 0
    total_input_tokens = 0
    total_output_tokens = 0

    for KEY in tqdm(list(final_values_json.keys()), desc="Cleaning values", unit="key"):

        res, it, ot = await GPT_clean_values_mapper_async(KEY, final_values_json[KEY]) # add or remove _G based on which function you want to use
        #print(f"Key: {KEY}, response: {res}")
        total_input_tokens += it
        total_output_tokens += ot

        Mapping_Table[KEY] = json.loads(repair_json(res))

    return Mapping_Table, total_input_tokens, total_output_tokens



async def GPT_clean_values_mapper_async(Key,values_list):
    
    SYS_Info = """
You normalize attribute values into clean canonical labels for faceted search.

Input:
- one attribute key
- a list of raw values for that key

Goal:
Produce a small, accurate set of canonical values that are suitable as UI filter options, and map each canonical value to the raw values it represents.

Core rules:

1. Normalize before clustering
- fix obvious typos
- ignore differences in case, spacing, punctuation, plural/singular, and minor wording variants
- treat spelling variants as equivalent when meaning is unchanged
- normalize equivalent unit expressions to one consistent format

2. Cluster by meaning, not wording
- merge values only when they express the same underlying meaning
- prefer the clearest standard label for the cluster
- do not keep separate canonicals just because wording differs
- remove redundant adjectives, filler words, and marketing language when they do not change the meaning
- do not invent information not supported by the input

3. Keep truly different values separate
- if quantity, size, material, rating, model, or another meaning-bearing detail differs, keep them separate
- measurement values must preserve both number and unit
- do not merge values that are merely related or belong to the same broad category

4. Discard unusable values
Discard any value that is:
- empty, malformed, placeholder-like, or meaningless
- free-text description rather than an attribute value
- incompatible with the key
- too vague to be a useful facet option
- a mixed or ambiguous value that cannot be normalized faithfully into one clear facet label

5. Canonical label style
- make canonical labels short, precise, and user-friendly
- use lowercase unless a term is conventionally uppercase
- prefer standard terminology
- canonical labels do not need to be verbatim copies of raw values

6. Mapping rules
- every canonical value must include all raw values mapped to it
- include only raw values from the input
- discarded values must not appear anywhere in the output
- a raw value may appear under only one canonical value unless the raw value genuinely expresses multiple distinct values of the same attribute

Output requirements:
- return JSON only
- preserve the input key exactly
- do not add explanations

Output schema:
{
  "key": "<original key>",
  "normalized_values": [
    {
      "c": "<canonical value>",
      "o": ["<raw value 1>", "<raw value 2>"]
    }
  ]
}
"""
    USER_PROMPT=f"Key: {Key}, list of values: {values_list} "

    message_text=[
    {
      "role": "system",
      "content": SYS_Info
    },
    {
      "role": "user",
      "content": USER_PROMPT
    },

    ]

    # completion =  await asyncio.to_thread(
    # client.chat.completions.create(
    # #model="gpt-35-turbo-16k",  
    # #model="gpt-4.1-nano",
    # #model="gpt-4o-mini",
    # #model="gpt-5-nano",
    # #model="gpt-5-mini",
    # model="gpt-4.1-mini",   
    # messages = message_text,
    # temperature=0,
    # response_format={"type": "json_object"}
    
    # ))

    completion = await asyncio.to_thread(
    client.chat.completions.create,
    model="gpt-4.1-mini",
    messages=message_text,
    temperature=0,
    response_format={"type": "json_object"}
)
    usage = completion.usage
    prompt_tokens = usage.prompt_tokens
    completion_tokens = usage.completion_tokens
    response = completion.choices[0].message.content
    return response, prompt_tokens, completion_tokens




def build_fast_lookup(Mapping_Table):
    def norm_key(k: str) -> str:
        k = str(k).strip().strip("'\"")
        k = k.replace("_", " ")
        return " ".join(k.split()).lower()

    key_map = {}      # normalized_key -> canonical_key
    value_map = {}    # canonical_key -> {raw_value: canonical_value}

    for table_key, entry in Mapping_Table.items():
        normalized = norm_key(table_key)
        key_map[normalized] = table_key

        vmap = {}

        # IMPORTANT: preserve order and first-match behavior
        for cluster in entry.get("normalized_values", []):
            c = cluster.get("c")

            for raw in cluster.get("o", []):
                # only assign if NOT already seen
                if raw not in vmap:
                    vmap[raw] = c

        value_map[table_key] = vmap

    return key_map, value_map


def Smart_Mapper_Loop(Mapping_Table, specs):
    def norm_key(k: str) -> str:
        k = str(k).strip().strip("'\"")
        k = k.replace("_", " ")
        return " ".join(k.split()).lower()

    key_map, value_map = build_fast_lookup(Mapping_Table)

    mapped_results = []

    for spec_item in specs:
        # initialize all keys as None
        mapped_spec = {k: None for k in Mapping_Table.keys()}

        for raw_key, raw_value in spec_item.items():
            normalized_key = norm_key(raw_key)

            canonical_key = key_map.get(normalized_key)
            if not canonical_key:
                continue

            canonical_value = value_map[canonical_key].get(raw_value)
            mapped_spec[canonical_key] = canonical_value

        mapped_results.append(mapped_spec)

    return mapped_results



# def Smart_Mapper_Loop(Mapping_Table, specs):
#     """
#     Mapping_Table: dict { facet_key: normalized_filter_object, ... }
#     specs: list of raw spec_item dicts (one per SKU)

#     Returns:
#       list of mapped specs (same length as specs)
#     """
#     mapped_results = []
#     for spec_item in tqdm(specs, desc="Mapping specs", total=len(specs)):
#         mapped_results.append(smart_mapper_specs(Mapping_Table, spec_item))
#     return mapped_results



# def smart_mapper_specs(Mapping_Table, spec_item):
#     """
#     Dense mapping:
#     - Output includes ALL keys from Mapping_Table
#     - If a key is missing in spec_item OR value doesn't map -> None
#     """

#     # start with all keys as None
#     mapped_spec = {k: None for k in Mapping_Table.keys()}

#     # map whatever exists in the raw spec item
    
#     for raw_key, raw_value in spec_item.items():
#         # debug_flag = False
#         # if raw_key.startswith("Max loading") and not (raw_key.endswith("kg") or raw_key.endswith("KG") or raw_key.endswith("Kg") or raw_key.endswith("worktable")):
#         #     print("Found raw key:", raw_key)
#         #     debug_flag = True
#         out = smart_mapper_single_key(Mapping_Table, {raw_key: raw_value})

#         # out is {matched_table_key: canonical_or_None} OR {raw_key: None} if key not found
#         for k, v in out.items():
#             if k in mapped_spec:
#                 mapped_spec[k] = v

#     return mapped_spec



# def smart_mapper_single_key(Mapping_Table, raw_json, debug_flag = False):
#     """
#     raw_json must contain exactly one key/value, e.g. {"Moving Type": "Crawle"}

#     Returns:
#       {matched_key: canonical_value_or_None}
#     """

#     if not isinstance(raw_json, dict) or len(raw_json) != 1:
#         raise ValueError("raw_json must be a dict with exactly ONE key/value pair")

#     raw_key, raw_value = next(iter(raw_json.items()))
   
#     # --- helper: normalize KEY ONLY (not values) ---
#     def norm_key(k: str) -> str:
#         k = str(k).strip()
#         # remove wrapping quotes if present
#         k = k.strip("'\"")
#         # unify underscores to spaces
#         k = k.replace("_", " ")
#         # collapse spaces and lowercase
#         k = " ".join(k.split()).lower()
#         return k

#     raw_key_n = norm_key(raw_key)

#     # 1) find mapping entry for this key
#     matched_entry = None
#     matched_table_key = None

#     for table_key, entry in Mapping_Table.items():
#         # if table_key == 'Max loading weight':
#             # if debug_flag:
#             #     print("normalized table key", norm_key(table_key))
#             #     print("table_key",table_key)
#             #     print("raw_key_n",raw_key_n)
#             #     print("norm_key(table_key) == raw_key_n", norm_key(table_key) == raw_key_n)
#         if norm_key(table_key) == raw_key_n:
#             matched_entry = entry
#             matched_table_key = table_key
#             break

#         # sometimes the canonical key is stored under entry["key"]
#         if isinstance(entry, dict) and "key" in entry and norm_key(entry["key"]) == raw_key_n:
#             matched_entry = entry
#             matched_table_key = entry["key"]
#             break

#     if matched_entry is None:
#         # key not found in mapping table
#         return {raw_key: None}

#     # 2) find canonical by exact membership in "o"
#     for cluster in matched_entry.get("normalized_values", []):
#         if raw_value in cluster.get("o", []):
#             # print("key", matched_entry.get("key"))
#             # print("RAW:", raw_value)
#             # print("O VALUES:", cluster.get("o", []))                
#             return {matched_table_key: cluster.get("c")}

#     # value not found in any cluster for this key
#     return {matched_table_key: None}



@run_in_thread
def final_cleaning_sync(mapped_results):
    """Synchronous version - will be run in thread"""
    return final_Cleaning_Mapped_Results(mapped_results)


def final_Cleaning_Mapped_Results(mapped_results):
    # 1️⃣ Collect unique values for each key
    unique_values = defaultdict(set)
    
    for item in mapped_results:
        for k, v in item.items():
            if v not in (None, "", "N/A", "null"):
                unique_values[k].add(str(v).strip())  # normalize a bit

    # 2️⃣ Determine which keys to keep (more than 1 unique value)
    print("unique_values",unique_values)
    keys_to_keep = {k for k, s in unique_values.items() if len(s) > 0}

    # 3️⃣ Filter mapped results keeping only meaningful keys
    print("keys to keep are", keys_to_keep)
    mapped_filtered_data = [
        {k: v for k, v in item.items() if k in keys_to_keep}
        for item in mapped_results
    ]

    return mapped_filtered_data




async def write_jsonl_async(cat_id, skus, p_names, mapped_results, urls):
    """Write JSONL file with periodic yields"""
    base_dir = Path(__file__).resolve().parent

    filepath = base_dir.parent.parent / f"processed_categories/standard_{str(cat_id)}.jsonl"
    
    with open(filepath, "w", encoding="utf-8") as f:
        for i, (sku, p_name, meta, url) in enumerate(zip(skus, p_names, mapped_results, urls)):
            # Yield every 100 items
            if i % 100 == 0 and i > 0:
                await asyncio.sleep(0)
            
            obj = {
                "sku": sku,
                "p_name": p_name,
                "metadata": meta,
                "page_url": url
            }
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")
    return filepath



def get_all_unique_values(mapped_results, skus, p_names, urls):
    unique_values_dict = {}
    
    for i, (map, sku, p_name, url) in enumerate(zip(mapped_results, skus, p_names, urls)):
        k = list(map.keys())[0]
        if map[k] is None:
            continue
        if map[k] in unique_values_dict:
            unique_values_dict[map[k]].append({"sku":sku, "p_name": p_name, "url": url})
        else:
            unique_values_dict[map[k]] = [{"sku":sku, "p_name": p_name, "url": url}]

    return unique_values_dict