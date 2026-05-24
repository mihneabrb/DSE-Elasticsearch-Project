"""
Phase 4 DSE - Distributed Elasticsearch Benchmark
Uses raw HTTP requests to avoid Python client version mismatch issues.

Scenarios:
  S1: 1 primary shard, 1 replica  (current Phase 3 default)
  S2: 3 primary shards, 1 replica (scaled scenario)
  S3: Fault tolerance (run after stopping es-node02 manually)

Usage:
  1) Make sure the 2-node cluster is up:  docker-compose up -d
  2) python benchmark_v2.py
"""
import csv
import json
import time
import requests

ES_URL = "http://localhost:9200"
INDEX = "pollution-monitoring-index"
CSV_FILE = "updated_pollution_dataset.csv"
BATCH_SIZE = 1000
SEARCH_ITERATIONS = 200


def es_request(method, path, data=None, params=None):
    url = f"{ES_URL}{path}"
    headers = {"Content-Type": "application/json"}
    if method == "GET":
        return requests.get(url, headers=headers, params=params,
                            data=json.dumps(data) if data else None)
    if method == "POST":
        return requests.post(url, headers=headers, params=params,
                             data=json.dumps(data) if data else None)
    if method == "PUT":
        return requests.put(url, headers=headers, params=params,
                            data=json.dumps(data) if data else None)
    if method == "DELETE":
        return requests.delete(url, headers=headers, params=params)
    if method == "HEAD":
        return requests.head(url, headers=headers, params=params)
    raise ValueError(method)


def bulk_request(ndjson_payload):
    url = f"{ES_URL}/_bulk"
    headers = {"Content-Type": "application/x-ndjson"}
    return requests.post(url, headers=headers, data=ndjson_payload,
                         params={"refresh": "false"})


def cluster_health():
    r = es_request("GET", "/_cluster/health")
    return r.json()


def create_index(shards, replicas=1):
    # Delete if exists
    es_request("DELETE", f"/{INDEX}")
    time.sleep(1)

    body = {
        "settings": {
            "number_of_shards": shards,
            "number_of_replicas": replicas,
            "refresh_interval": "1s"
        },
        "mappings": {
            "properties": {
                "Temperature": {"type": "float"},
                "Humidity": {"type": "float"},
                "PM2_5": {"type": "float"},
                "PM10": {"type": "float"},
                "NO2": {"type": "float"},
                "SO2": {"type": "float"},
                "CO": {"type": "float"},
                "Proximity_to_Industrial_Areas": {"type": "float"},
                "Population_Density": {"type": "integer"},
                "Air_Quality": {
                    "type": "text",
                    "fields": {"keyword": {"type": "keyword"}}
                }
            }
        }
    }
    r = es_request("PUT", f"/{INDEX}", body)
    if r.status_code not in (200, 201):
        print(f"[!] Create index failed: {r.status_code} {r.text}")
        return False
    return True


def ingest_csv():
    docs = 0
    batch_lines = []
    start = time.time()
    with open(CSV_FILE, encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            doc = {
                "Temperature": float(row["Temperature"]),
                "Humidity": float(row["Humidity"]),
                "PM2_5": float(row["PM2.5"]),
                "PM10": float(row["PM10"]),
                "NO2": float(row["NO2"]),
                "SO2": float(row["SO2"]),
                "CO": float(row["CO"]),
                "Proximity_to_Industrial_Areas":
                    float(row["Proximity_to_Industrial_Areas"]),
                "Population_Density": int(row["Population_Density"]),
                "Air_Quality": row["Air Quality"]
            }
            batch_lines.append(json.dumps({"index": {"_index": INDEX}}))
            batch_lines.append(json.dumps(doc))
            if len(batch_lines) // 2 >= BATCH_SIZE:
                bulk_request("\n".join(batch_lines) + "\n")
                docs += len(batch_lines) // 2
                batch_lines = []
        if batch_lines:
            bulk_request("\n".join(batch_lines) + "\n")
            docs += len(batch_lines) // 2
    duration = time.time() - start
    return docs, duration, docs / duration


def search_latency():
    """Returns avg latency (ms) for term, match, range queries."""
    es_request("POST", f"/{INDEX}/_refresh")

    queries = {
        "term":  {"query": {"term":  {"Air_Quality.keyword": "Moderate"}}},
        "match": {"query": {"match": {"Air_Quality": "Good"}}},
        "range": {"query": {"range": {"PM2_5": {"gt": 25.0}}}}
    }

    results = {}
    for name, q in queries.items():
        t0 = time.time()
        for _ in range(SEARCH_ITERATIONS):
            es_request("POST", f"/{INDEX}/_search", q)
        results[name] = ((time.time() - t0) / SEARCH_ITERATIONS) * 1000
    return results


def run_scenario(label, shards, replicas):
    print(f"\n[*] {label} (shards={shards}, replicas={replicas})")
    if not create_index(shards, replicas):
        return None
    docs, dur, thr = ingest_csv()
    lat = search_latency()
    print(f"    Ingested {docs} docs in {dur:.2f}s => {thr:.2f} docs/sec")
    print(f"    Term: {lat['term']:.2f}ms | Match: {lat['match']:.2f}ms | "
          f"Range: {lat['range']:.2f}ms")
    return {"docs": docs, "duration": dur, "throughput": thr, **lat}


def main():
    print("=== Phase 4 DSE Benchmark ===")
    try:
        h = cluster_health()
        print(f"Cluster: {h.get('cluster_name')} | status={h.get('status')} | "
              f"nodes={h.get('number_of_nodes')}")
    except Exception as e:
        print(f"[!] Cannot reach Elasticsearch at {ES_URL}: {e}")
        return

    results = {}
    results["S1_1shard_1replica"] = run_scenario(
        "Scenario 1: 1 primary shard + 1 replica", 1, 1)
    results["S2_3shards_1replica"] = run_scenario(
        "Scenario 2: 3 primary shards + 1 replica", 3, 1)

    print("\n" + "=" * 60)
    print(" SUMMARY")
    print("=" * 60)
    print(f"{'Metric':<22} | {'S1 (1 shard)':<14} | {'S2 (3 shards)'}")
    print("-" * 60)
    a, b = results["S1_1shard_1replica"], results["S2_3shards_1replica"]
    if a and b:
        print(f"{'Throughput (doc/s)':<22} | "
              f"{a['throughput']:>10.2f}     | {b['throughput']:>10.2f}")
        print(f"{'Term latency (ms)':<22} | "
              f"{a['term']:>10.2f}     | {b['term']:>10.2f}")
        print(f"{'Match latency (ms)':<22} | "
              f"{a['match']:>10.2f}     | {b['match']:>10.2f}")
        print(f"{'Range latency (ms)':<22} | "
              f"{a['range']:>10.2f}     | {b['range']:>10.2f}")

    # Save JSON for later use in the report
    with open("benchmark_results.json", "w") as f:
        json.dump(results, f, indent=2)
    print("\n[+] Results saved to benchmark_results.json")
    print("\n>>> For the fault tolerance test:")
    print("    1) docker stop es-node02")
    print("    2) curl http://localhost:9200/_cluster/health?pretty")
    print("    3) curl http://localhost:9200/pollution-monitoring-index/_count")
    print("    4) docker start es-node02   (then watch status return to green)")


if __name__ == "__main__":
    main()
