import pandas as pd
import requests
import json
import time

df = pd.read_csv('updated_pollution_dataset.csv')

url = "http://localhost:9200/pollution_index/_bulk"

bulk_data = ""
for _, row in df.iterrows():
    bulk_data += json.dumps({"index": {"_index": "pollution_index"}}) + "\n"
    bulk_data += row.to_json() + "\n"

start_time = time.time()

headers = {'Content-Type': 'application/x-ndjson'}
response = requests.post(url, data=bulk_data, headers=headers)

end_time = time.time()
duration = end_time - start_time

if response.status_code == 200:
    print(f"Succes! Date încărcate în {duration:.2f} secunde.")
    print(f"Throughput: {len(df)/duration:.2f} documente/secundă.")
else:
    print(f"Eroare: {response.text}")