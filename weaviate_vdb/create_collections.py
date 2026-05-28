# create_collections.py
"""
Creates a single collection 'Documents' with 3 shards distributed
across the 3-node Weaviate cluster.
"""
import weaviate
import requests
from weaviate.classes.config import Configure, Property, DataType

COLLECTION_NAME = "Documents"

client = weaviate.connect_to_local(port=8080, grpc_port=50051)

try:
    # Clean slate
    client.collections.delete(COLLECTION_NAME)

    # Single collection with 3 physical shards (one per cluster node)
    client.collections.create(
        name=COLLECTION_NAME,
        vectorizer_config=Configure.Vectorizer.none(),
        properties=[
            Property(name="title", data_type=DataType.TEXT),
            Property(name="content", data_type=DataType.TEXT),
            Property(name="client_id", data_type=DataType.TEXT),
            Property(name="category", data_type=DataType.TEXT),
            Property(name="created_at", data_type=DataType.DATE),
        ],
        sharding_config=Configure.sharding(
            desired_count=3,            # 3 physical shards
            virtual_per_physical=128,   # virtual shards for consistent hashing
        ),
        replication_config=Configure.replication(factor=1),
    )
    print(f"Created: {COLLECTION_NAME} (3 shards across cluster)")

    # Verify shard layout via REST API
    resp = requests.get(f"http://localhost:8080/v1/schema/{COLLECTION_NAME}/shards")
    shards = resp.json()
    print(f"\n{COLLECTION_NAME} shard layout:")
    print(f"{'Shard':<24} {'Node':<10} {'Status':<10} {'Objects'}")
    print("-" * 60)
    for s in shards:
        print(f"  {s['name']:<22} {s['nodeID']:<10} {s['status']:<10} {s['objectCount']}")

finally:
    client.close()