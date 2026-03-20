class Filter:
    def __init__(self, name, cleaned_values):
        self.name = name
        self.cleaned_values = cleaned_values


class FilterSet:
    def __init__(self, category_id, filters_list, jsonl_path):
        self.category_id = category_id
        self.filters_list = filters_list
        self.jsonl_path = jsonl_path
        