# 03_shard_analytics.py
"""
Queries the Weaviate REST API and Prometheus metrics to show:
  - Object count per shard per node
  - Shard balance ratio
  - Per-node memory/object stats
"""
import requests
import json
from rich.console import Console
from rich.table import Table
from rich.panel import Panel

console = Console()
WEAVIATE_URL = "http://localhost:8080"
PROM_PORTS = {"node1": 2112, "node2": 2113, "node3": 2114}


def get_cluster_nodes():
    resp = requests.get(f"{WEAVIATE_URL}/v1/nodes")
    return resp.json()["nodes"]


def get_shard_details(collection_name):
    resp = requests.get(f"{WEAVIATE_URL}/v1/schema/{collection_name}/shards")
    return resp.json()


def get_prometheus_metric(port, metric_name):
    """Scrape a specific metric from a node's Prometheus endpoint."""
    try:
        resp = requests.get(f"http://localhost:{port}/metrics", timeout=2)
        lines = resp.text.split("\n")
        results = []
        for line in lines:
            if line.startswith(metric_name):
                results.append(line)
        return results
    except Exception:
        return []


def show_cluster_overview():
    nodes = get_cluster_nodes()
    table = Table(title="Cluster Nodes", show_lines=True)
    table.add_column("Node", style="cyan")
    table.add_column("Status", style="green")
    table.add_column("Version")
    table.add_column("Shards", justify="right")
    table.add_column("Objects", justify="right")

    for node in nodes:
        shard_count = sum(len(s.get("shards", [])) for s in node.get("shards", []))
        object_count = sum(
            s.get("objectCount", 0)
            for col in node.get("shards", [])
            for s in col.get("shards", [])
        )
        table.add_row(
            node["name"],
            node["status"],
            node.get("version", "?"),
            str(shard_count),
            f"{object_count:,}",
        )
    console.print(table)


def show_shard_distribution(collection_name):
    shards = get_shard_details(collection_name)
    table = Table(title=f"Shard Distribution: {collection_name}", show_lines=True)
    table.add_column("Shard Name", style="cyan")
    table.add_column("Node", style="yellow")
    table.add_column("Status", style="green")
    table.add_column("Object Count", justify="right", style="bold")

    total = 0
    counts = []
    for s in shards:
        count = s["objectCount"]
        total += count
        counts.append(count)
        table.add_row(s["name"], s["nodeID"], s["status"], f"{count:,}")

    console.print(table)

    if len(counts) > 1 and total > 0:
        min_c, max_c = min(counts), max(counts)
        balance = min_c / max_c if max_c > 0 else 1.0
        avg = total / len(counts)
        console.print(f"  Total objects: {total:,}")
        console.print(f"  Avg per shard: {avg:,.0f}")
        console.print(f"  Min/Max ratio: {balance:.2%} (1.0 = perfectly balanced)")
        console.print(f"  Skew: {max_c - min_c:,} objects difference between largest and smallest")


def show_prometheus_shard_metrics():
    console.print(Panel("Per-Node Prometheus Metrics (LSM segments, queue length)", style="blue"))
    for node_name, port in PROM_PORTS.items():
        console.print(f"\n[cyan]{node_name}[/cyan] (:{port}):")

        obj_metrics = get_prometheus_metric(port, "weaviate_objects_count")
        for line in obj_metrics[:5]:
            console.print(f"  {line}")

        queue_metrics = get_prometheus_metric(port, "weaviate_async_operations_running")
        for line in queue_metrics[:3]:
            console.print(f"  {line}")


if __name__ == "__main__":
    console.print(Panel("Weaviate Sharding Analytics", style="bold magenta"))

    show_cluster_overview()
    console.print()

    show_shard_distribution("DocumentsSingleShard")
    console.print()

    show_shard_distribution("DocumentsSharded")
    console.print()

    show_prometheus_shard_metrics()