from collections import Counter, defaultdict
import pandas as pd
import json
from openai import OpenAI
import os

import re
import unicodedata

from pathlib import Path
from infrastructure.job_manager import JobManager

client = OpenAI(api_key= os.getenv("OPENAI_API_KEY"))


# def all_values_for_key_from_specs(
#     specs: list[dict],
#     target_key: str,
# ):
    

#     counter = Counter()

#     for sku_specs in specs:
#         if not isinstance(sku_specs, dict):
#             continue

#         for key, value in sku_specs.items():
#             if key == target_key:
#                 if value is not None and str(value).strip() != "":
#                     counter[value] += 1

#     # return top-k as list of dicts (easy to convert to DataFrame)
#     values_freq= [
#         {"spec_value": val, "frequency": freq}
#         for val, freq in counter.items()
#     ]
#     values= [item["spec_value"] for item in values_freq]
 
#     return values




def all_values_for_key_from_specs_optimized(
    specs: list[dict],
    target_keys: list[str],
):
    
    target_keys = set(target_keys)
    final_dict = {k: set() for k in target_keys}

    for sku_specs in specs:
        if not isinstance(sku_specs, dict):
            continue

        for key, value in sku_specs.items():
            if key in target_keys:
                if value is not None and str(value).strip() != "":
                    final_dict[key].add(value)
    return {k: list(v) for k, v in final_dict.items()}


def build_spec_summary_dataframe(specs_list):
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






def get_selected_keys_new(
    df_summary: pd.DataFrame,
    # black_list: set,
    specs: list[dict],
    category_id: str,
):
     
    # selected_keys = []
    significant_keys = df_summary["spec_key"].tolist()
    res_keys,prompt_tokens,completion_tokens= GPT_clean_keys_mapper(significant_keys)
    data = json.loads(res_keys)
    selected_keys=[item["c"] for item in data["normalized_keys"]]
    print("selected keys length is ", len(selected_keys))
    # print("res_keys is ", res_keys)
    specs_new= apply_canonical_keys_to_specs(specs, res_keys)
    # print("specs_new is ",specs_new)
    base_dir = Path(__file__).resolve().parent
    specs_path = base_dir.parent.parent / f"specs_files/specs_new_{category_id}.jsonl"
    selected_keys_path = base_dir.parent.parent / f"selected_keys/selected_keys_{category_id}.jsonl"
    tmp = specs_path.with_suffix(".tmp")
    tmp_selected = selected_keys_path.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        for item in specs_new:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")
    with open(tmp_selected, "w", encoding="utf-8") as f_selected:
        f_selected.write(json.dumps(selected_keys, ensure_ascii=False) + "\n")
    tmp_selected.replace(selected_keys_path)
    tmp.replace(specs_path)
    # data = json.loads(res_keys)
    # selected_keys=[item["c"] for item in data["normalized_keys"]]
    # df_summary = df_summary[df_summary["spec_key"].isin(selected_keys)]
    # df_summary_new = build_spec_summary_dataframe(specs_new)

    return specs_new, selected_keys



import json
from collections import defaultdict

def apply_canonical_keys_to_specs(specs_list, normalized_keys_result):
    """
    Apply canonical key mapping to a LIST of specs dictionaries.

    If multiple raw keys map to the same canonical key in one product,
    keep only the first unique value encountered.
    """

    # Handle tuple output from GPT function
    if isinstance(normalized_keys_result, tuple):
        normalized_keys_result = normalized_keys_result[0]

    # Parse JSON string if needed
    if isinstance(normalized_keys_result, str):
        normalized_keys_result = json.loads(normalized_keys_result)

    normalized_keys = normalized_keys_result.get("normalized_keys", [])

    # Build raw_key -> canonical_key lookup
    raw_to_canonical = {}
    for item in normalized_keys:
        canonical = item["c"]
        for raw_key in item.get("o", []):
            raw_to_canonical[raw_key] = canonical

    specs_new = []

    for specs in specs_list:
        merged = defaultdict(list)

        for raw_key, value in specs.items():
            canonical_key = raw_to_canonical.get(raw_key, raw_key)
            merged[canonical_key].append(value)

        cleaned_specs = {}
        for canonical_key, values in merged.items():
            seen = set()
            first_unique_value = None

            for v in values:
                marker = json.dumps(v, sort_keys=True, ensure_ascii=False) if isinstance(v, (dict, list)) else str(v)
                if marker not in seen:
                    seen.add(marker)
                    first_unique_value = v
                    break

            cleaned_specs[canonical_key] = first_unique_value

        specs_new.append(cleaned_specs)

    return specs_new



def GPT_clean_keys_mapper(raw_keys):
    SYS_Info= """
You normalize raw attribute keys into canonical attribute names.

You receive:
- a list of raw attribute keys

Your job:
Group raw keys that refer to the same underlying attribute and assign one clear canonical name to each group.

Instructions:
- normalize obvious typos, spelling variants, casing, punctuation, spacing, abbreviations, singular/plural, and formatting differences
- cluster keys by meaning, not wording
- merge keys only when they clearly represent the same attribute
- prefer standard, concise, user-friendly attribute names
- remove redundant wording, filler words, and minor phrasing differences when meaning is unchanged
- preserve important distinctions; do not merge keys that represent different attributes
- do not invent attributes not supported by the input
- use title case for canonical key names unless a term is conventionally uppercase
- prefer fewer canonical keys when multiple raw keys clearly mean the same thing
- discard keys that are empty, malformed, meaningless, overly generic, or unusable as attribute names
- every canonical key must include all raw keys mapped to it
- discarded keys must not appear in the output
- return JSON only

Output format:
{
  "normalized_keys": [
    {
      "c": "<canonical key>",
      "o": ["<raw key 1>", "<raw key 2>"]
    }
  ]
}
"""
    USER_PROMPT=f"Raw keys: {raw_keys}"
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

    completion = client.chat.completions.create(
    #model="gpt-35-turbo-16k",  
    #model="gpt-4.1-nano",
    #model="gpt-5-nano",
    model="gpt-4.1-mini",   
    messages = message_text,
    temperature=0,
    response_format={"type": "json_object"}
    
    )
    usage = completion.usage
    prompt_tokens = usage.prompt_tokens
    completion_tokens = usage.completion_tokens
    response = completion.choices[0].message.content
    return response, prompt_tokens, completion_tokens