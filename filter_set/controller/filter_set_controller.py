from fastapi import  Request
from infrastructure.websocket_manager import WebSocketManager
from filter_set.service.filter_set_service import process_category, get_unique_values, fetch_filters_initial, search
async def process_category_con(request: Request, websocket_manager:WebSocketManager):
    try:
        data = await request.json()
        category_id = data["category_id"]
        selected_keys = data["selected_keys"]
        await process_category(category_id, selected_keys, websocket_manager)
    except Exception as e:
        raise Exception(str(e))



async def get_unique_values_con(request: Request):
    data = await request.json()
    category_id = data["category_id"]
    selected_keys = data["selected_keys"]
    unique_vals = await get_unique_values(category_id, selected_keys)
    return unique_vals


async def fetch_filters_initial_con(request: Request):
    data = await request.json()
    cat_id = str(data["category_id"])
    counts = await fetch_filters_initial(cat_id)
    return counts

async def search_con(request: Request):
    data = await request.json()
    filters = data.get("filters", {}) or {}
    index_name = data.get("index_name")
    page = int(data.get("page", 1) or 1)
    page_size = int(data.get("page_size", 10) or 10)
    category_id = data["category_id"]
    facet_keys = data["__facet_keys__"]
    counts, items, pg, pg_size, total_value  = search(filters, index_name, page, page_size, category_id, facet_keys)
    return counts, items, pg, pg_size, total_value



