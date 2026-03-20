from lxml import html





def extract_kv_pairs(html_text):
    if not html_text or not str(html_text).strip():
        return {}

    tree = html.fromstring(html_text)
    kv = {}

    tables = tree.xpath("//table")
    for table in tables:
        rows = table.xpath(".//tr")
        for r in rows:
            cells = r.xpath(".//td")
            if len(cells) == 2:
                key = cells[0].text_content().strip()
                val = cells[1].text_content().strip()
                if key and val and key.lower() != "unit":
                    kv[key] = val

    return kv