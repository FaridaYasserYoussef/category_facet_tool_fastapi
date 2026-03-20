from category.service.category_service import get_all_categories
from fastapi import  Request
def get_all_categories_con(request: Request):
    categories = get_all_categories()
    return categories