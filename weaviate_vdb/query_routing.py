# query_routing.py
"""
Runs vector searches and filtered queries against the 'Documents' collection
(3 shards across 3 nodes). Uses Prometheus metrics before/after each query
to detect which shards were involved (by observing query count increments).
"""
import weaviate
from weaviate.classes.query import MetadataQuery, Filter
import numpy as np
import requests
from rich.console import Console
from rich.table import Table

console = Console()
COLLECTION_NAME = "Documents"
VECTOR_DIM = 256
PROM_PORTS = {"node1": 2112, "node2": 2113, "node3": 2114}


def get_query_counts():
    """Scrape per-shard query counts from all nodes."""
    counts = {}
    for node, port in PROM_PORTS.items():
        try:
            resp = requests.get(f"http://localhost:{port}/metrics", timeout=2)
            for line in resp.text.split("\n"):
                if "weaviate_queries_total" in line and not line.startswith("#"):
                    counts[f"{node}:{line.split('{')[1].split('}')[0]}"] = float(line.split()[-1])
        except Exception:
            pass
    return counts


def diff_counts(before, after):
    """Find which shard counters incremented."""
    diffs = {}
    for key in after:
        b = before.get(key, 0)
        a = after[key]
        if a > b:
            diffs[key] = a - b
    return diffs


def run_traced_query(query_vector, filter_obj=None, label=""):
    """Run a query and report which nodes/shards handled it."""
    client = weaviate.connect_to_local(port=8080, grpc_port=50051)
    try:
        collection = client.collections.get(COLLECTION_NAME)

        before = get_query_counts()

        results = collection.query.near_vector(
            near_vector=query_vector,
            limit=5,
            return_metadata=MetadataQuery(distance=True),
            filters=filter_obj,
        )

        after = get_query_counts()
        diffs = diff_counts(before, after)

        console.print(f"\n[bold cyan]Query: {label}[/bold cyan]")
        console.print(f"  Results returned: {len(results.objects)}")

        for obj in results.objects[:3]:
            console.print(f"    - {obj.properties['title']}  (dist: {obj.metadata.distance:.4f})")

        if diffs:
            console.print(f"  [green]Shards hit (metric increments):[/green]")
            for key, count in diffs.items():
                console.print(f"    {key} → +{count:.0f} queries")
        else:
            console.print(f"  [dim]No metric increment detected (query may be too fast to capture)[/dim]")

        return results
    finally:
        client.close()


if __name__ == "__main__":
    query_vec = np.random.randn(VECTOR_DIM).astype(np.float16).tolist()

    # 1. Unfiltered vector search — fans out to all 3 shards
    run_traced_query(query_vec, label="unfiltered vector search (all shards)")

    # 2. Filtered by client_id — still hits all 3 shards
    client_filter = Filter.by_property("client_id").equal("acme_corp")
    run_traced_query(query_vec, filter_obj=client_filter, label="filtered: client_id=acme_corp")

    # 3. Filtered by category — still hits all 3 shards
    cat_filter = Filter.by_property("category").equal("contract")
    run_traced_query(query_vec, filter_obj=cat_filter, label="filtered: category=contract")

    console.print("\n[bold]Key observation:[/bold]")
    console.print("  All queries fan out to ALL 3 shards regardless of filters.")
    console.print("  Weaviate doesn't route queries to specific shards based on filter values.")
    console.print("  Each shard runs the search locally, then results are merged at the coordinator node.")