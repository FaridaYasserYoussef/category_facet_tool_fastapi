from fastapi import  Request
from key.service.key_service import get_category_keys_sync, get_category_editing_keys
from infrastructure.job_manager import JobManager
async def get_category_keys_con(request: Request, job_manager:JobManager):
    data = await request.json()
    category_id = data["category_id"]
    category_sku_count = data["no_of_skus"]
    all_keys, selected_keys = await get_category_keys_sync(category_id, category_sku_count, job_manager)
    return all_keys, selected_keys 

async def get_category_editing_keys_con(request: Request):
    data = await request.json()
    category_id = data["category_id"]
    category_sku_count = data["no_of_skus"]
    category_keys, selected_keys, picked_keys = await get_category_editing_keys(category_id, category_sku_count)
    return category_keys, selected_keys, picked_keys