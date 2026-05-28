# 05_dashboard.py
"""
Run with: streamlit run 05_dashboard.py

Live dashboard showing:
  - Cluster health
  - Per-shard object distribution (bar chart)
  - Balance metrics over time
  - Per-node Prometheus metrics
"""
import streamlit as st
import requests
import plotly.graph_objects as go
import plotly.express as px
import time

WEAVIATE_URL = "http://localhost:8080"
PROM_PORTS = {"node1": 2112, "node2": 2113, "node3": 2114}

st.set_page_config(page_title="Weaviate Shard Analytics", layout="wide")
st.title("Weaviate Sharding Lab - Live Dashboard")


@st.cache_data(ttl=5)
def fetch_nodes():
    return requests.get(f"{WEAVIATE_URL}/v1/nodes").json()["nodes"]


@st.cache_data(ttl=5)
def fetch_shards(collection_name):
    return requests.get(f"{WEAVIATE_URL}/v1/schema/{collection_name}/shards").json()


@st.cache_data(ttl=5)
def fetch_prom_metric(port, prefix):
    try:
        resp = requests.get(f"http://localhost:{port}/metrics", timeout=2)
        return [l for l in resp.text.split("\n") if l.startswith(prefix)]
    except Exception:
        return []


# --- Cluster Health ---
st.header("Cluster Health")
nodes = fetch_nodes()
cols = st.columns(len(nodes))
for i, node in enumerate(nodes):
    with cols[i]:
        status = node["status"]
        color = "green" if status == "HEALTHY" else "red"
        st.markdown(f"**{node['name']}** — :{color}[{status}]")
        shard_count = sum(len(c.get("shards", [])) for c in node.get("shards", []))
        obj_count = sum(
            s.get("objectCount", 0)
            for c in node.get("shards", [])
            for s in c.get("shards", [])
        )
        st.metric("Shards", shard_count)
        st.metric("Objects", f"{obj_count:,}")

# --- Shard Distribution ---
st.header("Shard Distribution")

for coll_name in ["DocumentsSingleShard", "DocumentsSharded"]:
    try:
        shards = fetch_shards(coll_name)
    except Exception:
        st.warning(f"Collection {coll_name} not found. Run 01_create_collections.py first.")
        continue

    st.subheader(coll_name)

    shard_names = [s["name"][:12] + "..." for s in shards]
    shard_counts = [s["objectCount"] for s in shards]
    shard_nodes = [s["nodeID"] for s in shards]

    node_colors = {"node1": "#636EFA", "node2": "#EF553B", "node3": "#00CC96"}
    colors = [node_colors.get(n, "#999") for n in shard_nodes]

    fig = go.Figure(
        data=[go.Bar(
            x=shard_names,
            y=shard_counts,
            marker_color=colors,
            text=[f"{n}<br>{c:,} objs" for n, c in zip(shard_nodes, shard_counts)],
            textposition="auto",
        )]
    )
    fig.update_layout(
        xaxis_title="Shard",
        yaxis_title="Object Count",
        height=350,
        margin=dict(t=30),
    )
    st.plotly_chart(fig, use_container_width=True)

    if len(shard_counts) > 1:
        total = sum(shard_counts)
        min_c = min(shard_counts) if shard_counts else 0
        max_c = max(shard_counts) if shard_counts else 1
        balance = min_c / max_c if max_c > 0 else 1.0
        c1, c2, c3 = st.columns(3)
        c1.metric("Total Objects", f"{total:,}")
        c2.metric("Balance Ratio", f"{balance:.1%}")
        c3.metric("Max Skew", f"{max_c - min_c:,} objects")

# --- Prometheus Metrics ---
st.header("Per-Node Prometheus Metrics")
for node_name, port in PROM_PORTS.items():
    with st.expander(f"{node_name} (:{port})"):
        obj_lines = fetch_prom_metric(port, "weaviate_objects_count")
        if obj_lines:
            st.code("\n".join(obj_lines[:10]))
        query_lines = fetch_prom_metric(port, "weaviate_queries")
        if query_lines:
            st.code("\n".join(query_lines[:10]))

# --- Auto Refresh ---
st.markdown("---")
if st.button("Refresh Now"):
    st.cache_data.clear()
    st.rerun()

auto_refresh = st.checkbox("Auto-refresh every 5s", value=False)
if auto_refresh:
    time.sleep(5)
    st.cache_data.clear()
    st.rerun()