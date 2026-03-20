import os
from pathlib import Path

def category_exists(cat_id):
    base_dir = Path(__file__).resolve().parent
    folder_path = base_dir.parent.parent / "processed_categories"
    list_of_cats = [f.split(".")[0].split("_")[-1] for f in os.listdir(str(folder_path)) if f.endswith("jsonl")]
    if str(cat_id) in set(list_of_cats):
        return True
    else:
        return False
