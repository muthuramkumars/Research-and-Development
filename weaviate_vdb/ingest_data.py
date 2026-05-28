# ingest_data.py
"""
Inserts 10,000 documents with random embeddings into the 'Documents'
collection (3 shards across 3 nodes). Then verifies per-shard object
distribution to confirm data is spread across the cluster.
"""
import weaviate
from weaviate.classes.data import DataObject
import numpy as np
import requests
import time
import uuid
from datetime import datetime, timedelta
import random

COLLECTION_NAME = "Documents"
TOTAL_DOCS = 10_000
VECTOR_DIM = 256
BATCH_SIZE = 500

CLIENTS = ["acme_corp", "globex_inc", "initech", "umbrella_co", "stark_ind"]
CATEGORIES = ["contract", "invoice", "report", "memo", "presentation", "email"]


def generate_documents(n):
    """Generate n synthetic documents with random vectors."""
    docs = []
    for i in range(n):
        doc = DataObject(
            properties={
                "title": f"Document-{i:06d}",
                "content": f"This is the content of document {i} for client operations.",
                "client_id": random.choice(CLIENTS),
                "category": random.choice(CATEGORIES),
                "created_at": (datetime.now() - timedelta(days=random.randint(0, 365))).isoformat() + "Z",
            },
            vector=np.random.randn(VECTOR_DIM).astype(np.float16).tolist(),
            uuid=uuid.uuid5(uuid.NAMESPACE_DNS, f"doc-{i}"),
        )
        docs.append(doc)
    return docs


def show_shard_distribution():
    """Query the REST API to show how objects are distributed across shards."""
    resp = requests.get(f"http://localhost:8080/v1/schema/{COLLECTION_NAME}/shards")
    shards = resp.json()
    total = sum(s["objectCount"] for s in shards)

    print(f"\n{'Shard':<24} {'Node':<10} {'Objects':<10} {'% of Total'}")
    print("-" * 60)
    for s in shards:
        pct = (s["objectCount"] / total * 100) if total > 0 else 0
        print(f"  {s['name']:<22} {s['nodeID']:<10} {s['objectCount']:<10} {pct:.1f}%")
    print(f"{'':24} {'TOTAL':<10} {total}")


if __name__ == "__main__":
    print(f"Generating {TOTAL_DOCS} documents (dim={VECTOR_DIM})...")
    docs = generate_documents(TOTAL_DOCS)

    client = weaviate.connect_to_local(port=8080, grpc_port=50051)
    try:
        collection = client.collections.get(COLLECTION_NAME)

        print(f"Ingesting into '{COLLECTION_NAME}' (3 shards)...")
        start = time.perf_counter()

        with collection.batch.fixed_size(batch_size=BATCH_SIZE) as batch:
            for doc in docs:
                batch.add_object(
                    properties=doc.properties,
                    vector=doc.vector,
                    uuid=doc.uuid,
                )

        elapsed = time.perf_counter() - start
        print(f"  Done in {elapsed:.2f}s  |  Throughput: {TOTAL_DOCS/elapsed:.0f} docs/s")

        show_shard_distribution()
    finally:
        client.close()