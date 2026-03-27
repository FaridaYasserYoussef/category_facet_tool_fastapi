from fastapi import FastAPI
import logging
from fastapi.middleware.cors import CORSMiddleware
from apitally.fastapi import ApitallyMiddleware
from infrastructure.websocket_manager import WebSocketManager
from infrastructure.job_manager import JobManager
from category.controller.category_controller import get_all_categories_con
from key.controller.key_controller import get_category_keys_con, get_category_editing_keys_con
from filter_set.controller.filter_set_controller import process_category_con, get_unique_values_con, fetch_filters_initial_con, search_con
from fastapi import WebSocket, Request
from pathlib import Path
from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse
import os
from fastapi.staticfiles import StaticFiles

from dotenv import load_dotenv
load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BUILD_DIR = Path(__file__).parent / "build"

BASE_DIR = Path(__file__).resolve().parent
PROCESSED_DIR = BASE_DIR / "processed_categories"
app = FastAPI()
app.mount("/static", StaticFiles(directory=BUILD_DIR / "static"), name="static")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], 
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# app.add_middleware(
#     ApitallyMiddleware,
#     client_id=os.getenv("APITALLY_CLIENT_ID"),
#     env="prod",  # or "dev"

#     # Optionally enable and configure request logging
#     enable_request_logging=True,
#     log_request_headers=True,
#     log_request_body=True,
#     log_response_body=True,
#     capture_logs=True,
#     capture_traces=False,  # requires instrumentation
# )

websocket_manager = WebSocketManager()
job_manager = JobManager()

@app.websocket("/ws/updates")
async def websocket_endpoint(ws: WebSocket):
    await websocket_manager.connect(ws)



@app.post("/get_all_categories")
def get_all_categories(request: Request):
    try:
        categories_list = get_all_categories_con(request)
        return {"detail": "success", "categories": categories_list}
    except Exception as e:
        logger.error(str(e))
        return {"detail": "fail", "message": str(e)}



@app.post("/get_category_keys")
async def get_category_keys(request: Request):
    try:
        all_keys, selected_keys  = await get_category_keys_con(request, job_manager)
        return {"detail": "success", "all_keys": all_keys, "selected_keys": selected_keys}
    except Exception as e:
        logger.error(str(e))
        return {"detail": "fail", "message": str(e)}


@app.post("/fetch_keys_for_category_editing")
async def fetch_keys_for_category_editing(request: Request):
    try:
        all_keys, selected_keys, picked_keys = await get_category_editing_keys_con(request)
        print(picked_keys)
        return {"detail": "success", "all_keys": all_keys, "selected_keys": selected_keys, "picked_keys": picked_keys}
    except Exception as e:
        logger.error(str(e))
        return {"detail": "fail", "message": str(e)}

@app.post("/clean_key_values")
async def get_clean_key_values(request: Request):
    try:
        unique_values = await get_unique_values_con(request)
        return {"detail": "success", "unique_values": unique_values}
    except Exception as e:
        logger.error(str(e))
        return {"detail": "fail", "message": str(e)}

@app.post("/process_category")
async def process_category(request: Request):
    try:
        await process_category_con(request, websocket_manager)
    except Exception as e:
        logger.error(str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/fetch_filters_initial")
async def fetch_filters_initial(request: Request):
    try:
        filters = await fetch_filters_initial_con(request)
        return {
            "detail": "success",
            "filters": filters,
        }
    except Exception as e:
         logger.error(str(e))
         return {"detail": "fail", "message": str(e)}


@app.post("/search")
async def search(request: Request):
    try:
        counts, items, page, page_size, total_value = await search_con(request)
        return {
            "detail": "success",
            "counts": counts,
            "items": items,
            "page": page,
            "page_size": page_size,
            "total": total_value
        }
    except Exception as e:
        logger.error(str(e))
        return {"detail": "fail", "message": str(e)}


@app.post("/download_category_jsonl")
async def download_category_jsonl(request:Request):
    data = await request.json()
    filename = data["filename"]
    file_path = PROCESSED_DIR / filename
    print("file_path is", file_path)
    if not str(file_path).startswith(str(PROCESSED_DIR)):
        print("Invalid file path")
        raise HTTPException(status_code=400, detail="Invalid file path")

    if not file_path.exists():
        print("File not found")
        raise HTTPException(status_code=404, detail="File not found")

    return FileResponse(
        path=file_path,
        filename=filename,
        media_type="application/octet-stream"
    )


@app.get("/{full_path:path}")
async def serve_react_app(full_path: str):
    file_path = BUILD_DIR / full_path

    if file_path.exists() and file_path.is_file():
        return FileResponse(file_path)

    return FileResponse(BUILD_DIR / "index.html")


