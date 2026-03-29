import json

def write_json_report(data, filename="report.json"):
    data = sorted(data.items(), key=lambda x: x[0])
    with open(filename, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)