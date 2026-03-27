from infrastructure.websocket_manager import WebSocketManager
from filter_set.service.utils import *
from filter_set.repository.filter_set_repository import get_metadata_keys_for_category, get_facet_counts, search_rep, es_indexing_setup_basic_sync


async def process_category(category_id, selected_keys, websocket_manager):
    category_id = str(category_id)
    # websocket_manager = WebSocketManager()
    if category_id in websocket_manager.general_state:
        await websocket_manager.broadcast_general_update({"state_message": f"Category {category_id} is already being processed", "category_id": category_id})
        return
    # if category_exists(category_id):
    #     await websocket_manager.broadcast_general_update({"state_message": f"Category Found", "progress": 100, "filename": f"standard_{str(category_id)}.jsonl", "success_reason": "category_found", "category_id": category_id})
    #     return [], 0, 0
    websocket_manager.general_state[category_id] = {"state_message": f"Fetching category {category_id}", "progress": 0, "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])
    base_dir = Path(__file__).resolve().parent
    parquet_path = str( base_dir.parent.parent / f"partitioned_parquet_files/category_id={str(category_id)}.parquet")
    specs, skus, p_names,category_name, urls = await fetch_items_sync(parquet_path, str(category_id))

    websocket_manager.general_state[category_id] = {"state_message": f"Fetched category {category_id}", "progress": 5, "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])
    
    if len(skus) == 0:
        await websocket_manager.broadcast_general_update({"state_message": "category not found", "progress": 0, "category_id": category_id})
        websocket_manager.broadcast_general_update = {}
        return
        # raise Exception("category not found")
    
    if len(skus) < 20:
        print(f"Category {category_id} has less than 20 items. Skipping processing.")
        await websocket_manager.broadcast_general_update({"state_message": f"category too small", "progress": 0, "category_id": category_id})
        websocket_manager.broadcast_general_update = {}
        return
        # raise Exception("category too small")
        # return [], 0, 0
    


    websocket_manager.general_state[category_id] = {"state_message": f"Generating final Json for category {category_id}", "progress": 15, "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    final_values_json = generate_final_json(specs, selected_keys)

    websocket_manager.general_state[category_id] = {"state_message": f"Generated final Json for category {category_id}", "progress": 25, "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    websocket_manager.general_state[category_id] = {"state_message": f"Generating Mapping Table for category {category_id}", "progress": 30, "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    Mapping_Table, total_input_tokens, total_output_tokens = await Get_Mapping_Table_async(final_values_json)

    websocket_manager.general_state[category_id] = {"state_message": f"Generated Mapping Table for category {category_id}", "progress": 35, "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    websocket_manager.general_state[category_id] = {"state_message": f"Performing smart mapping for category {category_id}", "progress": 45, "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    mapped_results = await smart_mapper_loop_sync(Mapping_Table, specs)

    websocket_manager.general_state[category_id] = {"state_message": f"Performed smart mapping for category {category_id}", "progress": 55 , "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    websocket_manager.general_state[category_id] = {"state_message": f"Performing final cleaning for category {category_id}", "progress": 65 , "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    mapped_results = await final_cleaning_sync(mapped_results)

    websocket_manager.general_state[category_id] = {"state_message": f"Performed final cleaning for category {category_id}", "progress": 75 , "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    websocket_manager.general_state[category_id] = {"state_message": f"Storing Jsonl file for category {category_id}", "progress": 80,  "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    os.makedirs(base_dir.parent.parent / "processed_categories", exist_ok=True)
    
    # Write in chunks to allow event loop to process
    f_path = await write_jsonl_async(category_id, skus, p_names, mapped_results, urls)
    
    websocket_manager.general_state[category_id] = {"state_message": f"Stored Jsonl file for category {category_id}", "progress": 85, "filename": f"standard_{str(category_id)}.jsonl",  "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    websocket_manager.general_state[category_id] = {"state_message": f"Indexing Products for category {category_id}", "progress": 87, "filename": f"standard_{str(category_id)}.jsonl",  "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    # index jsonl 
    prods_dict = await es_indexing_setup_basic_sync(f_path, category_id, "products_index_new_basic")
    if prods_dict["indexed"] == 0:
        if os.path.exists(f_path):
            os.remove(f_path)
        await websocket_manager.broadcast_general_update({"state_message": "failed to index products", "progress": 0, "category_id": category_id})
        websocket_manager.broadcast_general_update = {}
        return

    websocket_manager.general_state[category_id] = {"state_message": f"Indexed {prods_dict["indexed"]} Products for category {category_id}", "progress": 100, "filename": f"standard_{str(category_id)}.jsonl", "success_reason": "generated_file", "category_id": category_id}
    await websocket_manager.broadcast_general_update(websocket_manager.general_state[category_id])

    websocket_manager.general_state.pop(category_id, None)

    return mapped_results,total_input_tokens, total_output_tokens





async def get_unique_values(category_id, selected_keys):
    category_id = str(category_id)
    
    base_dir = Path(__file__).resolve().parent
    parquet_path = str( base_dir.parent.parent / f"partitioned_parquet_files/category_id={str(category_id)}.parquet")
    specs, skus, p_names,category_name, urls = await fetch_items_sync(parquet_path, str(category_id))

    
    if len(skus) == 0:

        raise Exception("category not found")
    
    if len(skus) < 20:
        raise Exception(f"Category {category_id} has less than 20 items. Skipping processing.")
       


    final_values_json = generate_final_json(specs, selected_keys)


    Mapping_Table, total_input_tokens, total_output_tokens = await Get_Mapping_Table_async(final_values_json)

    
    mapped_results = await smart_mapper_loop_sync(Mapping_Table, specs)


    mapped_results = await final_cleaning_sync(mapped_results)

    unique_vals = get_all_unique_values(mapped_results, skus, p_names, urls)
    return unique_vals



async def fetch_filters_initial(cat_id):
     unique_filters = list(set(get_metadata_keys_for_category(cat_id)))
     counts_dict = {
            "__facet_keys__": unique_filters,
            "category_id": str(cat_id)
        }
     counts = get_facet_counts("products_index_new_basic", counts_dict)
     return counts

     
def search(filters, index_name, page, page_size, category_id, facet_keys):
    counts, items, pg, pg_size, total_value = search_rep(filters, index_name, page, page_size, category_id, facet_keys)
    return counts, items, pg, pg_size, total_value