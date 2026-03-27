from key.repository.key_repository import fetch_items_from_parquet
from pathlib import Path
from key.service.utils import *
from key.model.key_model import CatKey

from infrastructure.job_manager import JobManager

import asyncio


async def get_category_editing_keys(cat_id, total_skus):
    specs_new = []
    selected_keys = []
    picked_keys = []
    base_dir = Path(__file__).resolve().parent
    specs_path = base_dir.parent.parent / f"specs_files/specs_new_{cat_id}.jsonl"
    selected_keys_path = base_dir.parent.parent / f"selected_keys/selected_keys_{cat_id}.jsonl"
    existing_category_path = base_dir.parent.parent / f"processed_categories/standard_{cat_id}.jsonl"
    with open(specs_path, "r", encoding="utf-8") as f:
            for line in f:
                specs_new.append(json.loads(line))
    with open(selected_keys_path, "r", encoding="utf-8") as f_selected:
        selected_keys = json.loads(f_selected.readline())

    with open(existing_category_path, "r", encoding="utf-8") as f_existing:
        for line in f_existing:
            picked_keys = list(json.loads(line)["metadata"].keys())
            break

    df_summary_new = build_spec_summary_dataframe(specs_new)
    print("df summary new shape: ", df_summary_new.shape)
    category_keys = []
    uncleaned_vals_dict = all_values_for_key_from_specs_optimized(specs_new, list(df_summary_new["spec_key"]))
    for _, row in df_summary_new.iterrows():
        sku_percentage = round((row["key_frequency"] / total_skus) * 100, 2)
      
        category_keys.append(
            CatKey(
                name=row["spec_key"],
                sku_count=row["key_frequency"],
                sku_percentage=sku_percentage,
                uncleaned_values=uncleaned_vals_dict[row["spec_key"]]
            )
        )
    
    return category_keys, selected_keys, picked_keys
    

    


async def get_category_keys_sync(cat_id, total_skus, job_manager: JobManager):
    specs_new = []
    selected_keys = []
    base_dir = Path(__file__).resolve().parent
    specs_path = base_dir.parent.parent / f"specs_files/specs_new_{cat_id}.jsonl"
    selected_keys_path = base_dir.parent.parent / f"selected_keys/selected_keys_{cat_id}.jsonl"
    if os.path.exists(specs_path) and os.path.exists(selected_keys_path):
        print("specs selected_keys files already exist")
        with open(specs_path, "r", encoding="utf-8") as f:
            for line in f:
                specs_new.append(json.loads(line))
        with open(selected_keys_path, "r", encoding="utf-8") as f_selected:
            selected_keys = json.loads(f_selected.readline())

    else:
        print("specs file does not exist")
        future, start_job = await job_manager.create_job(cat_id)

        if start_job:
            try:
                parquet_path = base_dir.parent.parent / f"partitioned_parquet_files/category_id={cat_id}.parquet"

                specs, _, _, _, _ = fetch_items_from_parquet(str(parquet_path), str(cat_id))

                df_summary = build_spec_summary_dataframe(specs)
                print("df summary shape: ", df_summary.shape)
                # df_summary = df_summary[
                #     df_summary["spec_key"].apply(lambda x: normalize_key(x) != "")
                # ].reset_index(drop=True)
                cutoff_percentage = 3  # e.g., 3% — adjust as needed
                
                df_summary = df_summary[
                    (df_summary["key_frequency"] / total_skus * 100) >= cutoff_percentage
                ]
                print("df filtered summary shape: ", df_summary.shape)
                specs_new, selected_keys = await asyncio.to_thread(
                    get_selected_keys_new,
                    df_summary,
                    specs,
                    cat_id
                )

                await job_manager.finish(cat_id, (specs_new, selected_keys))

            except Exception as e:
                await job_manager.fail(cat_id, e)
                raise

        else:
            specs_new, selected_keys = await future


    df_summary_new = build_spec_summary_dataframe(specs_new)
    print("df summary new shape: ", df_summary_new.shape)
    category_keys = []
    uncleaned_vals_dict = all_values_for_key_from_specs_optimized(specs_new, list(df_summary_new["spec_key"]))
    for _, row in df_summary_new.iterrows():
        sku_percentage = round((row["key_frequency"] / total_skus) * 100, 2)
      
        category_keys.append(
            CatKey(
                name=row["spec_key"],
                sku_count=row["key_frequency"],
                sku_percentage=sku_percentage,
                uncleaned_values=uncleaned_vals_dict[row["spec_key"]]
            )
        )

    return category_keys, selected_keys



