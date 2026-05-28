# Weaviate Vector Database: A Deep Dive into Distributed Systems

A comprehensive guide covering distributed consensus, Raft protocol, cluster architecture, sharding, replication, and production deployment — explained from first principles.

---

## Table of Contents

1. [The Big Picture](#the-big-picture)
2. [Docker & Networking Fundamentals](#docker--networking-fundamentals)
3. [Consensus: The Core Problem](#consensus-the-core-problem)
4. [Raft Protocol: How Machines Agree](#raft-protocol-how-machines-agree)
5. [Cluster Architecture: Three Layers](#cluster-architecture-three-layers)
6. [Sharding: Splitting Data Across Nodes](#sharding-splitting-data-across-nodes)
7. [Replication: Surviving Failures](#replication-surviving-failures)
8. [Query Routing: How Reads Work](#query-routing-how-reads-work)
9. [Write Path: How Insertions Work](#write-path-how-insertions-work)
10. [Failure Scenarios & Recovery](#failure-scenarios--recovery)
11. [Local Development Setup](#local-development-setup)
12. [Production Kubernetes Deployment](#production-kubernetes-deployment)
13. [Observability & Monitoring](#observability--monitoring)
14. [Security](#security)
15. [Backup & Disaster Recovery](#backup--disaster-recovery)

---

## The Big Picture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        YOUR APPLICATION                                  │
│               "Find documents similar to this query"                     │
└───────────────────────────────────┬─────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                         WEAVIATE CLUSTER                                 │
│                                                                         │
│   ┌─────────┐     ┌─────────┐     ┌─────────┐     ┌─────────┐        │
│   │  Node 1 │◄───►│  Node 2 │◄───►│  Node 3 │◄───►│  Node N │        │
│   │         │     │         │     │         │     │         │        │
│   │ Shard A │     │ Shard B │     │ Shard C │     │ Shard D │        │
│   │ Shard D'│     │ Shard A'│     │ Shard B'│     │ Shard C'│        │
│   └─────────┘     └─────────┘     └─────────┘     └─────────┘        │
│                                                                         │
│   Data is SHARDED (split) across nodes for scale                        │
│   Data is REPLICATED (copied) across nodes for safety                   │
│   Schema is managed by RAFT consensus for consistency                   │
└─────────────────────────────────────────────────────────────────────────┘
```

A Weaviate cluster solves three fundamental problems:

1. **Too much data for one machine** → Split it across machines (sharding)
2. **Machines can die** → Keep copies on multiple machines (replication)
3. **All machines must agree on structure** → Use a consensus protocol (Raft)

---

## Docker & Networking Fundamentals

### What Docker Does

Docker runs your applications in isolated containers. Each container is like a lightweight virtual machine with its own filesystem, network, and processes.

```
┌─────────────────────────────────────────────────────────┐
│  Your Host Machine (WSL / Linux / Mac)                  │
│                                                         │
│   ┌────────────┐  ┌────────────┐  ┌────────────┐      │
│   │ Container  │  │ Container  │  │ Container  │      │
│   │ weaviate-1 │  │ weaviate-2 │  │ weaviate-3 │      │
│   │            │  │            │  │            │      │
│   │ Own IP     │  │ Own IP     │  │ Own IP     │      │
│   │ Own FS     │  │ Own FS     │  │ Own FS     │      │
│   │ Own procs  │  │ Own procs  │  │ Own procs  │      │
│   └────────────┘  └────────────┘  └────────────┘      │
│          │               │               │              │
│   ┌──────┴───────────────┴───────────────┴──────┐      │
│   │         Docker Bridge Network               │      │
│   │         (virtual ethernet switch)           │      │
│   │         172.18.0.0/16                       │      │
│   └─────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────┘
```

### Bridge Network Driver

The `bridge` driver creates an isolated virtual LAN:

- Containers get private IPs (172.18.0.2, 172.18.0.3, etc.)
- Containers can reach each other by hostname
- The outside world CANNOT reach containers unless you map ports
- Docker runs a built-in DNS server at 127.0.0.11 inside each container

```
Docker Network Drivers:
┌──────────┬─────────────────────────────────────────────────────────┐
│ bridge   │ Isolated virtual LAN on one host (DEFAULT, what we use) │
│ host     │ Container shares host network directly (no isolation)   │
│ none     │ No networking at all                                    │
│ overlay  │ Spans multiple physical machines (Docker Swarm / K8s)   │
└──────────┴─────────────────────────────────────────────────────────┘
```

### DNS Inside Docker

```
Built-in DNS Server (127.0.0.11):
┌─────────────────────────────────────────┐
│  weaviate-node-1  →  172.18.0.2        │
│  weaviate-node-2  →  172.18.0.3        │
│  weaviate-node-3  →  172.18.0.4        │
└─────────────────────────────────────────┘

When Weaviate code does: connect("weaviate-node-2:8300")
  1. OS asks DNS: "What's weaviate-node-2?"
  2. DNS responds: 172.18.0.3
  3. TCP connection opens to 172.18.0.3:8300
```

### Port Mapping: Host ↔ Container

```
ports:
  - "8080:8080"      Host port 8080 → Container port 8080
  - "8081:8080"      Host port 8081 → Container port 8080

Your terminal:  curl localhost:8080  → reaches container 1
                curl localhost:8081  → reaches container 2

Between containers: they use internal IPs directly, no port mapping needed.
Ports 7946, 7947, 8300 are ONLY for inter-container traffic.
```

### IP Address Limits

```
Default subnet: 172.18.0.0/16
  2^16 = 65,536 addresses
  - 3 reserved (network, broadcast, gateway)
  = 65,533 usable container IPs

For 3 containers, this is a non-issue.
Docker refuses to create containers if IPs run out.
```

---

## Consensus: The Core Problem

### Why Do We Need It?

You have 5 machines. A user creates a collection. ALL 5 must agree it exists.

```
WITHOUT consensus:
  Node 1: "Documents exists, 3 shards"
  Node 2: "Documents exists, 3 shards"
  Node 3: (crashed mid-update) "Documents? Never heard of it"
  Node 4: "Documents exists, 3 shards"
  Node 5: (network delay) "Documents has 2 shards"
  
  ═══ SPLIT BRAIN ═══ BROKEN CLUSTER ═══

WITH consensus:
  Either ALL nodes accept the change, or NONE do.
  No in-between state is possible.
```

### Definition

**Consensus** = a protocol guaranteeing that multiple machines agree on a single value/decision, even when some machines fail.

Guarantees:
1. **Agreement**: All healthy nodes have the same data
2. **Validity**: The agreed value was actually proposed (not fabricated)
3. **Termination**: A decision IS reached (no infinite hanging)
4. **Fault tolerance**: Minority failures don't block progress

### The Majority Rule

```
5 nodes → need 3 to agree → tolerate 2 failures
3 nodes → need 2 to agree → tolerate 1 failure
7 nodes → need 4 to agree → tolerate 3 failures

Formula: quorum = ⌊N/2⌋ + 1
```

Why majority? Because **two majorities always overlap**:

```
5 nodes: [A, B, C, D, E]

Write majority:  {A, B, C}      (3/5 confirmed write)
Read majority:   {C, D, E}      (3/5 asked during read)
                  ↑
              Node C is in BOTH groups
              It can confirm the write happened
              
This is why majority-based systems guarantee consistency.
```

### Analogy

5 judges voting on a verdict:
- 3/5 must agree for the verdict to pass
- If 1 judge is absent: remaining 4 can still reach 3-majority
- If 3 judges are absent: remaining 2 CANNOT decide → system halts safely

---

## Raft Protocol: How Machines Agree

### Why Raft?

| Algorithm | Problem |
|---|---|
| **Paxos** | Same guarantees as Raft, but notoriously hard to implement |
| **2PC** | Blocks if coordinator dies |
| **Gossip alone** | Eventually consistent — can't guarantee simultaneous agreement |
| **ZAB** | Requires running separate ZooKeeper cluster |
| **PBFT** | Designed for adversarial nodes (blockchain). Very slow |
| **Raft** | Simple, proven, easy to debug. Used by etcd, CockroachDB, Consul |

### Node States

Every Raft node is in exactly one of three states:

```
┌──────────────────────────────────────────────────────────────────┐
│                                                                  │
│    ┌──────────┐       timeout       ┌───────────┐               │
│    │          │ ──────────────────► │           │               │
│    │ FOLLOWER │                     │ CANDIDATE │               │
│    │          │ ◄────────────────── │           │               │
│    └──────────┘    loses election   └───────────┘               │
│         ▲                                │                       │
│         │                                │ wins election          │
│         │         leader dies            ▼                       │
│         │                          ┌──────────┐                  │
│         └────────────────────────  │  LEADER  │                  │
│                                    └──────────┘                  │
│                                                                  │
│  FOLLOWER:  Passive. Listens for heartbeats from leader.         │
│  CANDIDATE: Running for election. Requesting votes.              │
│  LEADER:    Accepts writes. Replicates to followers.             │
└──────────────────────────────────────────────────────────────────┘
```

### Leader Election — Complete Walkthrough

**NOT round-robin.** Raft uses **randomized timeout-based election**.

#### Phase 1: Peaceful Operation

```
Leader (node-1) sends heartbeats every 150ms:

  node-1 ──heartbeat──► node-2    "I'm alive, term=5"
  node-1 ──heartbeat──► node-3    "I'm alive, term=5"
  node-1 ──heartbeat──► node-4    "I'm alive, term=5"
  node-1 ──heartbeat──► node-5    "I'm alive, term=5"

All followers reset their election timer on each heartbeat.
As long as heartbeats arrive, no election happens.
```

#### Phase 2: Leader Dies

```
node-1: *crashes*

Each follower has a RANDOM election timeout (150-300ms):
  node-2: 312ms
  node-3: 287ms
  node-4: 198ms  ← SHORTEST (fires first!)
  node-5: 256ms

After 198ms with no heartbeat:
  node-4: "Leader is dead. I'm becoming a candidate."
```

The **randomness is the key trick**. It makes it very unlikely that two nodes start an election simultaneously.

#### Phase 3: Voting

```
node-4: increments term to 6
node-4: votes for itself (1 vote)
node-4 → node-2: "RequestVote(term=6, lastLogIndex=47)"
node-4 → node-3: "RequestVote(term=6, lastLogIndex=47)"
node-4 → node-5: "RequestVote(term=6, lastLogIndex=47)"

Voting rules (each node checks):
  ✓ "Have I voted for someone else in term 6?" → No
  ✓ "Is candidate's log at least as up-to-date as mine?" → Yes (index 47 >= 47)
  → Grant vote

node-2 → node-4: "YES" ✓
node-3 → node-4: "YES" ✓
node-5 → node-4: "YES" ✓
```

#### Phase 4: Victory

```
node-4: "I have 4/5 votes (self + 2,3,5). Majority!"
node-4: "I am LEADER for term 6"
node-4: immediately sends heartbeats to all followers
```

#### Split Vote (Rare Edge Case)

```
What if node-3 and node-4 fire at the same millisecond?

node-3: "Vote for me!"     node-4: "Vote for me!"
         │                           │
         ▼                           ▼
node-2 votes for node-3    node-5 votes for node-4
node-3: 2 votes            node-4: 2 votes

NEITHER gets majority → election fails
Both wait a NEW random timeout → one fires first → wins
Usually resolves in 1-2 extra rounds (<500ms total)
```

### Term: The Logical Clock

```
Term 1: node-1 is leader
Term 2: node-1 re-elected
Term 3: node-1 crashes → node-4 elected
Term 4: node-4 still leader (no election needed)
Term 5: node-4 steps down → node-2 elected
...

Rules:
  - Term only increments during elections
  - Message with higher term → recipient knows it's out of date
  - Message with lower term → rejected as stale
```

### Log Replication — How Writes Propagate

```
Client → Leader: "Create collection Documents"

┌────────────────────────────────────────────────────────────────┐
│ Step 1: Leader appends to local log (UNCOMMITTED)              │
│                                                                │
│   Leader's Log: [..., index 47, index 48: "Create Documents"]  │
│                                         └── uncommitted        │
└────────────────────────────────────────────────────────────────┘
                         │
                         ▼
┌────────────────────────────────────────────────────────────────┐
│ Step 2: Leader sends AppendEntries to all followers            │
│                                                                │
│   Leader → node-2: "Append index 48"                           │
│   Leader → node-3: "Append index 48"                           │
│   Leader → node-5: "Append index 48"                           │
└────────────────────────────────────────────────────────────────┘
                         │
                         ▼
┌────────────────────────────────────────────────────────────────┐
│ Step 3: Followers acknowledge                                  │
│                                                                │
│   node-2 → Leader: "OK" ✓                                     │
│   node-3 → Leader: "OK" ✓                                     │
│   node-5 → (slow, no reply yet)                                │
│                                                                │
│   Count: 3 confirmations (leader + node-2 + node-3) = MAJORITY │
└────────────────────────────────────────────────────────────────┘
                         │
                         ▼
┌────────────────────────────────────────────────────────────────┐
│ Step 4: Leader COMMITS the entry                               │
│                                                                │
│   Leader: "index 48 is committed — applying to state machine"  │
│   Leader → Client: "Collection created successfully"           │
│                                                                │
│   Next heartbeat tells followers: "commit up to index 48"      │
│   Followers apply it to their state machines too.              │
└────────────────────────────────────────────────────────────────┘
```

### Safety Guarantees

| Threat | How Raft Prevents It |
|---|---|
| Two leaders at once | Each term has at most 1 leader (majority can only grant 1 vote) |
| Stale leader writes | Old leader's term is lower → followers reject |
| New leader missing data | Only nodes with the most complete log can win elections |
| Network partition | Partition with majority continues; minority halts |
| Log conflicts after crash | Leader forces followers to overwrite conflicting entries |

### Network Partition (Split Brain)

```
Network splits:
  [node-1, node-2]  │  [node-3, node-4, node-5]
     2 nodes        │       3 nodes (MAJORITY)
                    │
  Cannot elect      │  node-4 becomes leader
  Cannot commit     │  Can commit (3/5 quorum)
  HALTS safely      │  Continues serving

When network heals:
  node-1, node-2 discover higher term
  They become followers of node-4
  Replay missing log entries → fully synced
```

---

## Cluster Architecture: Three Layers

Weaviate uses three separate communication systems:

```
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  LAYER 1: GOSSIP (memberlist)          Port 7946                │
│  ─────────────────────────────────────────────────              │
│  Purpose: "Who is alive in the cluster?"                        │
│  Protocol: Peer-to-peer, no leader, rumor-spreading             │
│  What it does:                                                  │
│    • Node discovery (find new nodes)                            │
│    • Failure detection (heartbeat/ping)                         │
│    • Membership list (who's in, who's out)                      │
│  Guarantee: Eventually consistent (best-effort, not exact)      │
│                                                                 │
│  Think of it as: People chatting at a party, spreading news     │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  LAYER 2: RAFT (consensus)             Port 8300                │
│  ─────────────────────────────────────────────────              │
│  Purpose: "What is the agreed truth?"                           │
│  Protocol: Leader-based, strict ordering                        │
│  What it does:                                                  │
│    • Schema changes (create/delete collections)                 │
│    • Shard assignments (which shard on which node)              │
│    • Cluster membership changes (add/remove voters)             │
│  Guarantee: Strong consistency (all-or-nothing)                 │
│                                                                 │
│  Think of it as: A courtroom with a judge making final rulings  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  LAYER 3: DATA FORWARDING              Port 7947                │
│  ─────────────────────────────────────────────────              │
│  Purpose: "Move actual objects between nodes"                   │
│  Protocol: Direct gRPC between specific nodes                   │
│  What it does:                                                  │
│    • Forward objects to correct shard owner                     │
│    • Fan-out queries to all shards                              │
│    • Merge partial results                                      │
│    • Replicate objects to replica nodes                         │
│  Guarantee: Depends on consistency_level setting                │
│                                                                 │
│  Think of it as: Delivery trucks moving packages between        │
│                  warehouses                                      │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### What Uses Raft vs What Doesn't

| Operation | Uses Raft? | Why |
|---|---|---|
| Create collection | Yes | All nodes must know the schema |
| Delete collection | Yes | All nodes must remove it |
| Insert object | **No** | Just forward to correct shard |
| Vector search | **No** | Fan-out to shards, merge results |
| Node joins cluster | Yes | Cluster membership is consensus |
| Update shard status | Yes | All nodes need consistent view |

---

## Sharding: Splitting Data Across Nodes

### Why Shard?

One node has limited RAM, CPU, and disk. With 100 million vectors at 1KB each = 100GB. A single machine might not fit that in memory for fast search.

Solution: split the collection into pieces (shards), each on a different node.

### How It Works: Consistent Hashing

```
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  Step 1: Object arrives with UUID                               │
│          UUID = "a3f2b1c4-..."                                  │
│                                                                 │
│  Step 2: Hash the UUID                                          │
│          murmur3("a3f2b1c4-...") = 2847593                      │
│                                                                 │
│  Step 3: Map to virtual shard                                   │
│          2847593 % 384 = virtual_shard_127                      │
│                                                                 │
│  Step 4: Map virtual shard to physical shard                    │
│          virtual_shard_127 → physical_shard_1 (on node-2)       │
│                                                                 │
│  Step 5: Route to node-2                                        │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### Virtual Shards: The Extra Layer

```
Configuration:
  desired_count = 3          (3 physical shards)
  virtual_per_physical = 128 (128 virtual slots per physical)
  Total virtual shards = 384

Physical Shard 0 (node-1): owns virtual slots 0-127
Physical Shard 1 (node-2): owns virtual slots 128-255
Physical Shard 2 (node-3): owns virtual slots 256-383

Object UUID → hash → lands on virtual slot 201 → Physical Shard 1 → node-2
```

**Why not hash directly to 3 physical shards?**

If you add a 4th node, you'd need to rehash ALL data. With virtual shards:

```
Before (3 nodes): 384 virtual slots split 128/128/128
After (4 nodes):  384 virtual slots split 96/96/96/96

Only ~25% of virtual slots move to the new node.
Only ~25% of data needs to be transferred.
This is consistent hashing — minimal data movement on scaling.
```

**Analogy:**

A mailroom with 3 workers. Instead of splitting A-I / J-R / S-Z (breaks badly if you add a 4th worker), divide into 384 numbered bins. Each worker owns ~128 bins. Adding a 4th worker = hand over some bins with minimal disruption.

### Shard Configuration in Code

```python
client.collections.create(
    name="Documents",
    sharding_config=Configure.sharding(
        desired_count=3,            # 3 physical shards
        virtual_per_physical=128,   # 128 virtual slots per physical
    ),
)
```

### Limits

- Maximum physical shards = total virtual shards (384 in this case)
- If you need more, recreate with higher `virtual_per_physical`
- In practice, 128 virtual per physical handles up to 384 nodes

---

## Replication: Surviving Failures

### Replication Factor

```
replication_factor = 1:  Each object on exactly 1 node (no safety net)
replication_factor = 2:  Each object on 2 nodes (tolerate 1 failure)
replication_factor = 3:  Each object on 3 nodes (tolerate 2 failures, RECOMMENDED)
```

### How Replication Works

```
Collection: Documents, 3 shards, replication_factor=2, 5 nodes

Shard 0: primary=node-1, replica=node-3
Shard 1: primary=node-2, replica=node-4
Shard 2: primary=node-3, replica=node-5

Write to shard-0:
  → node-1 (primary): writes locally
  → node-1 → node-3 (replica): replicates
  → Both confirm → write committed
```

### Consistency Levels

```
┌──────────┬───────────────────────────────────┬─────────┬──────────┐
│  Level   │  Meaning                          │  Speed  │  Safety  │
├──────────┼───────────────────────────────────┼─────────┼──────────┤
│  ONE     │  1 node confirms → success        │  Fast   │  Risky   │
│  QUORUM  │  Majority confirms → success      │  Medium │  Safe    │
│  ALL     │  ALL replicas confirm → success   │  Slow   │  Safest  │
└──────────┴───────────────────────────────────┴─────────┴──────────┘
```

### Quorum Math

```
replication_factor = 3

Write with QUORUM: need 2/3 to confirm
Read with QUORUM:  ask 2/3 nodes

Write quorum + Read quorum > replication_factor
     2       +      2      > 3  ✓

This guarantees at least 1 node in the read set has the latest write.
This is called "quorum intersection."
```

---

## Query Routing: How Reads Work

### Vector Search (Fan-Out)

```
Client → "Find 5 nearest vectors to query_vector"
            │
            ▼
    Load Balancer picks node-2 (any healthy node)
            │
            ▼
    node-2 becomes COORDINATOR
            │
    ┌───────┼───────────────────────┐
    ▼       ▼           ▼           ▼
  node-1  node-2      node-3      node-4
  shard-0  shard-1    shard-2     shard-3
    │        │           │           │
    ▼        ▼           ▼           ▼
  top-5    top-5       top-5       top-5
  local    local       local       local
    │        │           │           │
    └────────┴─────┬─────┴───────────┘
                   ▼
           node-2 MERGES all results
           picks global top-5
                   │
                   ▼
           Returns to client

KEY INSIGHT: ALL shards are queried regardless of filters.
Weaviate cannot route by filter value — it doesn't know which
shard holds objects matching client_id="acme_corp".
```

### Get-by-ID (Direct Routing)

```
Client → "Get object with UUID abc-123"
            │
            ▼
    Coordinator hashes UUID:
      murmur3("abc-123") % 384 = virtual_shard_201
      virtual_shard_201 → physical_shard_1 → node-2
            │
            ▼
    Route directly to node-2's shard
    Return single object

This is O(1) — no fan-out needed.
```

### What Happens If a Shard's Node is Down

```
WITH replication_factor=1:
  Shard on dead node → that portion of results is MISSING
  Vector search returns partial results (degraded)
  Get-by-ID returns ERROR if object is on dead node

WITH replication_factor=2+:
  Primary dead → coordinator tries replica
  Replica responds → full results returned
  User never notices the failure
```

---

## Write Path: How Insertions Work

### Batch Insert: Complete Flow

```
Batch of 500 objects → coordinator (node-2)

Step 1: HASH each object's UUID to determine target shard
┌────────────────────────────────────────────────────────────┐
│  Object-001: murmur3(uuid) → shard-0 (node-1)             │
│  Object-002: murmur3(uuid) → shard-2 (node-3)             │
│  Object-003: murmur3(uuid) → shard-1 (node-2, local!)     │
│  ... (repeat for all 500)                                  │
│                                                            │
│  Result:                                                   │
│    95 objects → shard-0 (node-1)                           │
│    108 objects → shard-1 (node-2, local)                   │
│    102 objects → shard-2 (node-3)                          │
│    97 objects → shard-3 (node-4)                           │
│    98 objects → shard-4 (node-5)                           │
└────────────────────────────────────────────────────────────┘

Step 2: FORWARD sub-batches to respective nodes (port 7947)
┌────────────────────────────────────────────────────────────┐
│  node-2 → node-1: "Write these 95 objects"    (gRPC)      │
│  node-2: writes 108 objects locally            (direct)    │
│  node-2 → node-3: "Write these 102 objects"   (gRPC)      │
│  node-2 → node-4: "Write these 97 objects"    (gRPC)      │
│  node-2 → node-5: "Write these 98 objects"    (gRPC)      │
└────────────────────────────────────────────────────────────┘

Step 3: Each node WRITES to local storage
┌────────────────────────────────────────────────────────────┐
│  For each object:                                          │
│    1. Write to LSM tree (on-disk key-value store)          │
│    2. Insert vector into HNSW graph (in-memory index)      │
│    3. Update inverted index (for property filtering)       │
│    4. Acknowledge to coordinator                           │
└────────────────────────────────────────────────────────────┘

Step 4: Coordinator AGGREGATES responses
┌────────────────────────────────────────────────────────────┐
│  node-1: "95/95 done" ✓                                   │
│  local:  "108/108 done" ✓                                 │
│  node-3: "102/102 done" ✓                                 │
│  node-4: "97/97 done" ✓                                   │
│  node-5: "98/98 done" ✓                                   │
│                                                            │
│  → Client: "500/500 objects inserted"                      │
└────────────────────────────────────────────────────────────┘
```

### What Happens If 2 Nodes Are Dead During Insert

```
replication_factor=1 (your setup):
  node-4: DEAD → 97 objects FAIL
  node-5: DEAD → 98 objects FAIL
  Result: "Failed to send 195 objects in batch of 500"
  Those objects are NOT stored anywhere. Client must retry.

replication_factor=2:
  shard-3: primary=node-4(DEAD), replica=node-1(alive)
  shard-4: primary=node-5(DEAD), replica=node-2(alive)
  → Coordinator routes to replicas instead
  → All 500 succeed ✓

replication_factor=3 with QUORUM:
  Each shard on 3 nodes. Need 2/3 to confirm.
  Even with 2 dead nodes → at least 2 replicas alive somewhere
  → All 500 succeed ✓
```

---

## Failure Scenarios & Recovery

### Scenario 1: Single Node Crash

```
node-3 crashes while cluster is running

Gossip layer: detects failure within ~5 seconds (missed heartbeats)
Raft: if node-3 was leader → new election in <500ms
      if node-3 was follower → no impact on consensus
Data: objects on node-3's shards are UNAVAILABLE (if RF=1)
      or served by replicas (if RF≥2)
Recovery: K8s restarts pod → node-3 loads data from persistent volume
          → rejoins cluster → syncs from Raft log → healthy
```

### Scenario 2: Network Partition

```
[node-1, node-2]  |  [node-3, node-4, node-5]
   MINORITY       |       MAJORITY

Minority side:
  - Cannot elect leader (2/5 < quorum)
  - Cannot commit writes
  - Read-only or errors
  - Load balancer marks them as unhealthy (readiness probe fails)

Majority side:
  - Elects new leader if needed
  - Continues all operations normally
  - Serves all client traffic

When partition heals:
  - node-1, node-2 see higher term
  - Become followers, replay missing log entries
  - Full cluster restored
```

### Scenario 3: Lagging Followers (Slow Sync)

```
Leader commits entries 45, 46, 47, 48
node-2: has up to 48 ✓
node-3: has up to 48 ✓
node-4: stuck at 45 (slow disk, network congestion)

What happens on read from node-4?
  Schema reads: node-4 knows it's behind → redirects to leader
                OR returns error "leader not found"
  Data reads: node-4 can serve its local shards (data doesn't go through Raft)
              but might miss schema changes (new properties, etc.)

How node-4 catches up:
  Leader keeps sending AppendEntries for 46, 47, 48
  node-4 applies them when it can
  No manual intervention needed — Raft self-heals
```

### Scenario 4: Complete Data Loss (Volume Destroyed)

```
node-3's persistent volume is corrupted/deleted

With replication_factor=1:
  Data on node-3's shards is PERMANENTLY LOST
  Only recoverable from backup (S3 snapshot)

With replication_factor≥2:
  node-3 restarts with empty volume
  Rejoins cluster
  Other nodes detect it's empty
  Full re-sync from replicas → data restored
  (This can take hours for large datasets)
```

---

## Local Development Setup

### docker-compose.yml — Annotated

```yaml
# docker-compose.yml
# Spins up a 3-node Weaviate cluster on your local machine.
version: '3.8'

services:
  weaviate-node-1:
    image: cr.weaviate.io/semitechnologies/weaviate:1.28.4
    hostname: weaviate-node-1          # DNS name on the Docker network
    command:
      - --host=0.0.0.0                 # bind to all interfaces
      - --port=8080                    # REST API port
      - --scheme=http                  # no TLS (local dev only)
    ports:
      - "8080:8080"                    # REST: your code connects here
      - "50051:50051"                  # gRPC: Python client uses this
      - "2112:2112"                    # Prometheus metrics
    environment:
      QUERY_DEFAULTS_LIMIT: 25                        # max results if not specified
      AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED: 'true' # no auth (dev only!)
      PERSISTENCE_DATA_PATH: '/var/lib/weaviate'      # where data is stored
      DEFAULT_VECTORIZER_MODULE: 'none'               # you provide vectors
      CLUSTER_HOSTNAME: 'node1'                       # Raft node identity
      CLUSTER_GOSSIP_BIND_PORT: '7946'                # gossip protocol port
      CLUSTER_DATA_BIND_PORT: '7947'                  # inter-node data port
      CLUSTER_JOIN: 'weaviate-node-1:7946,weaviate-node-2:7946,weaviate-node-3:7946'
      RAFT_JOIN: 'weaviate-node-1:8300,weaviate-node-2:8300,weaviate-node-3:8300'
      RAFT_BOOTSTRAP_EXPECT: 3                        # wait for 3 nodes before electing
      PROMETHEUS_MONITORING_ENABLED: 'true'
      LOG_LEVEL: 'debug'
    volumes:
      - weaviate-data-1:/var/lib/weaviate             # persistent storage
    networks:
      - weaviate-cluster                              # join the cluster network

  # Node 2 and 3 are identical except:
  #   - Different hostname/CLUSTER_HOSTNAME
  #   - Different host port mappings (8081, 8082 to avoid conflicts)
  #   - Different volume names
  # (See full file for details)

volumes:
  weaviate-data-1:    # Docker-managed persistent volume for node 1
  weaviate-data-2:    # Docker-managed persistent volume for node 2
  weaviate-data-3:    # Docker-managed persistent volume for node 3

networks:
  weaviate-cluster:
    driver: bridge    # isolated virtual network with built-in DNS
```

### Environment Variables: Who Reads Them

```
docker-compose.yml "environment:" section
         │
         │ Docker sets these as OS env vars inside container
         ▼
/bin/weaviate (Go binary) calls os.Getenv() on startup
         │
         ▼
Configures internal modules:
  CLUSTER_HOSTNAME      → memberlist module (gossip identity)
  CLUSTER_GOSSIP_BIND_PORT → opens TCP/UDP listener
  CLUSTER_DATA_BIND_PORT   → opens gRPC server for inter-node data
  CLUSTER_JOIN          → dials these addresses to discover peers
  RAFT_JOIN             → dials these for consensus
  RAFT_BOOTSTRAP_EXPECT → waits for N peers before first election
  PERSISTENCE_DATA_PATH → storage engine (LSM tree, HNSW, Raft log)
  PROMETHEUS_MONITORING_ENABLED → starts metrics server on :2112
  LOG_LEVEL             → zerolog filter
```

### Running the Setup

```bash
# Start cluster (detached mode, runs in background)
docker compose up -d

# Wait 15 seconds for Raft election, then verify
curl -s http://localhost:8080/v1/nodes | python3 -m json.tool

# Create collection (3 shards across 3 nodes)
python create_collections.py

# Ingest 10,000 documents
python ingest_data.py

# Run queries and observe shard routing
python query_routing.py

# Stop and destroy everything (including data)
docker compose down -v
```

---

## Production Kubernetes Deployment

### Why Kubernetes Over Docker Compose

| Capability | Docker Compose | Kubernetes |
|---|---|---|
| Auto-restart on crash | ❌ Manual | ✅ Automatic (seconds) |
| Scale up/down | ❌ Edit file, restart | ✅ `kubectl scale --replicas=10` |
| Rolling updates | ❌ Downtime | ✅ Zero downtime |
| Spread across machines | ❌ Single host only | ✅ Multi-host, anti-affinity |
| Health checks | ❌ None | ✅ Liveness + readiness probes |
| Resource limits | ❌ Unlimited | ✅ CPU/RAM caps per pod |
| Persistent storage | Docker volumes (local) | Cloud SSDs (survive machine death) |
| Secrets management | ❌ Plain text env vars | ✅ Encrypted secrets |
| Network policies | ❌ Everything open | ✅ Firewall per pod |

### Complete File Set

#### `namespace.yaml`

```yaml
# Namespace: an isolated virtual cluster.
# All our resources are scoped here, separate from other teams.
apiVersion: v1
kind: Namespace
metadata:
  name: vector-search
  labels:
    team: search-platform
    environment: production
```

#### `secrets.yaml`

```yaml
# Stores sensitive credentials. Never commit real values to git.
# In production, use External Secrets Operator + AWS Secrets Manager.
apiVersion: v1
kind: Secret
metadata:
  name: weaviate-secrets
  namespace: vector-search
type: Opaque
stringData:
  admin-api-key: "wv-prod-admin-key-REPLACE-ME"
  readonly-api-key: "wv-prod-read-key-REPLACE-ME"
  backup-s3-access-key: "AKIAIOSFODNN7EXAMPLE"
  backup-s3-secret-key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
---
apiVersion: v1
kind: Secret
metadata:
  name: openai-secrets
  namespace: vector-search
type: Opaque
stringData:
  api-key: "sk-proj-REPLACE-ME"
```

#### `weaviate-statefulset.yaml`

```yaml
# StatefulSet: manages stateful pods with stable identity + persistent storage.
# Unlike Deployment (for stateless apps), StatefulSet gives each pod:
#   - A predictable name: weaviate-0, weaviate-1, weaviate-2...
#   - Its own persistent disk that survives restarts
#   - Ordered or parallel startup
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: weaviate
  namespace: vector-search
spec:
  serviceName: weaviate-headless    # required: links to headless service for DNS
  replicas: 5                        # 5 Weaviate nodes
  podManagementPolicy: Parallel      # start all at once (not sequential)

  selector:
    matchLabels:
      app: weaviate                  # pods with this label belong to this set

  template:
    metadata:
      labels:
        app: weaviate
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "2112"

    spec:
      # Give Weaviate 2 minutes to flush data before forced kill
      terminationGracePeriodSeconds: 120

      # ANTI-AFFINITY: spread pods across different physical machines.
      # If one machine dies, you lose at most 1 Weaviate node.
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - labelSelector:
                matchLabels:
                  app: weaviate
              topologyKey: kubernetes.io/hostname

      containers:
        - name: weaviate
          image: cr.weaviate.io/semitechnologies/weaviate:1.28.4
          args: ["--host=0.0.0.0", "--port=8080", "--scheme=http"]

          ports:
            - containerPort: 8080
              name: http
            - containerPort: 50051
              name: grpc
            - containerPort: 7946
              name: gossip
            - containerPort: 7947
              name: data
            - containerPort: 8300
              name: raft
            - containerPort: 2112
              name: metrics

          # Resource requests/limits
          resources:
            requests:           # guaranteed minimum
              memory: "24Gi"
              cpu: "4"
            limits:             # hard ceiling
              memory: "32Gi"
              cpu: "8"

          env:
            - name: CLUSTER_HOSTNAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name    # auto: "weaviate-0", "weaviate-1", etc.

            - name: CLUSTER_JOIN
              value: "weaviate-0.weaviate-headless:7946,weaviate-1.weaviate-headless:7946,weaviate-2.weaviate-headless:7946,weaviate-3.weaviate-headless:7946,weaviate-4.weaviate-headless:7946"

            - name: RAFT_JOIN
              value: "weaviate-0.weaviate-headless:8300,weaviate-1.weaviate-headless:8300,weaviate-2.weaviate-headless:8300,weaviate-3.weaviate-headless:8300,weaviate-4.weaviate-headless:8300"

            - name: RAFT_BOOTSTRAP_EXPECT
              value: "5"

            - name: PERSISTENCE_DATA_PATH
              value: /var/lib/weaviate

            - name: DEFAULT_VECTORIZER_MODULE
              value: none

            - name: AUTHENTICATION_APIKEY_ENABLED
              value: "true"
            - name: AUTHENTICATION_APIKEY_ALLOWED_KEYS
              valueFrom:
                secretKeyRef:
                  name: weaviate-secrets
                  key: admin-api-key

            - name: QUERY_DEFAULTS_LIMIT
              value: "25"
            - name: PROMETHEUS_MONITORING_ENABLED
              value: "true"
            - name: LOG_LEVEL
              value: "info"
            - name: LIMIT_RESOURCES
              value: "true"

            - name: BACKUP_S3_BUCKET
              value: "company-weaviate-backups"
            - name: AWS_REGION
              value: "us-east-1"

          volumeMounts:
            - name: weaviate-data
              mountPath: /var/lib/weaviate

          # LIVENESS PROBE: "Is the process alive?"
          # Fail 3 times → K8s kills and restarts the pod
          livenessProbe:
            httpGet:
              path: /v1/.well-known/live
              port: 8080
            initialDelaySeconds: 120
            periodSeconds: 10
            failureThreshold: 3

          # READINESS PROBE: "Can it serve traffic?"
          # Fail → removed from load balancer (no traffic routed here)
          readinessProbe:
            httpGet:
              path: /v1/.well-known/ready
              port: 8080
            initialDelaySeconds: 10
            periodSeconds: 5
            failureThreshold: 3

  # Each pod gets its own persistent SSD (auto-provisioned by cloud provider)
  volumeClaimTemplates:
    - metadata:
        name: weaviate-data
      spec:
        accessModes: ["ReadWriteOnce"]
        storageClassName: gp3-encrypted    # AWS gp3 SSD, AES-256 encrypted
        resources:
          requests:
            storage: 500Gi
```

#### `weaviate-service-headless.yaml`

```yaml
# Headless Service: no virtual IP, just DNS records per pod.
# Creates entries like:
#   weaviate-0.weaviate-headless.vector-search.svc.cluster.local
#   weaviate-1.weaviate-headless.vector-search.svc.cluster.local
# This is how Weaviate nodes find each other.
apiVersion: v1
kind: Service
metadata:
  name: weaviate-headless
  namespace: vector-search
spec:
  clusterIP: None            # THIS makes it headless
  selector:
    app: weaviate
  ports:
    - name: gossip
      port: 7946
    - name: data
      port: 7947
    - name: raft
      port: 8300
```

#### `weaviate-service-public.yaml`

```yaml
# Regular Service: ONE virtual IP that round-robins across all healthy pods.
# Your app connects to: weaviate.vector-search.svc.cluster.local:8080
# K8s automatically routes to a healthy pod.
apiVersion: v1
kind: Service
metadata:
  name: weaviate
  namespace: vector-search
spec:
  type: ClusterIP            # internal to cluster only
  selector:
    app: weaviate
  ports:
    - name: http
      port: 8080
    - name: grpc
      port: 50051
```

#### `weaviate-ingress.yaml`

```yaml
# Ingress: exposes the service to the internet with HTTPS.
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: weaviate-ingress
  namespace: vector-search
  annotations:
    cert-manager.io/cluster-issuer: letsencrypt-prod          # auto TLS certs
    nginx.ingress.kubernetes.io/proxy-body-size: "100m"       # allow large batches
    nginx.ingress.kubernetes.io/proxy-read-timeout: "300"     # 5 min timeout
    nginx.ingress.kubernetes.io/limit-rps: "100"              # rate limit
spec:
  ingressClassName: nginx
  tls:
    - hosts:
        - weaviate.api.yourcompany.com
      secretName: weaviate-tls-cert
  rules:
    - host: weaviate.api.yourcompany.com
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: weaviate
                port:
                  number: 8080
```

#### `weaviate-pdb.yaml`

```yaml
# Pod Disruption Budget: prevents K8s from killing too many pods at once
# during upgrades, node drains, or maintenance.
# "Always keep at least 3 pods running" → Raft quorum never lost.
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: weaviate-pdb
  namespace: vector-search
spec:
  minAvailable: 3
  selector:
    matchLabels:
      app: weaviate
```

#### `network-policy.yaml`

```yaml
# Firewall rules: only approved pods can reach Weaviate.
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: weaviate-access
  namespace: vector-search
spec:
  podSelector:
    matchLabels:
      app: weaviate
  policyTypes: [Ingress]
  ingress:
    # Inter-node traffic (gossip, raft, data)
    - from:
        - podSelector: { matchLabels: { app: weaviate } }
      ports:
        - port: 7946
        - port: 7947
        - port: 8300
    # App services can reach REST/gRPC
    - from:
        - podSelector: { matchLabels: { app: search-service } }
        - podSelector: { matchLabels: { app: ingestion-service } }
      ports:
        - port: 8080
        - port: 50051
    # Prometheus can scrape metrics
    - from:
        - namespaceSelector: { matchLabels: { name: monitoring } }
      ports:
        - port: 2112
```

#### `search-service-deployment.yaml`

```yaml
# Your application that queries Weaviate.
# Stateless — can scale to any number of replicas.
apiVersion: apps/v1
kind: Deployment
metadata:
  name: search-service
  namespace: vector-search
spec:
  replicas: 3
  selector:
    matchLabels:
      app: search-service
  template:
    metadata:
      labels:
        app: search-service
    spec:
      containers:
        - name: app
          image: yourcompany/search-service:v2.3.1
          ports:
            - containerPort: 8000
          env:
            - name: WEAVIATE_URL
              value: "http://weaviate.vector-search.svc.cluster.local:8080"
            - name: WEAVIATE_GRPC_URL
              value: "weaviate.vector-search.svc.cluster.local:50051"
            - name: WEAVIATE_API_KEY
              valueFrom:
                secretKeyRef:
                  name: weaviate-secrets
                  key: admin-api-key
          resources:
            requests: { memory: "512Mi", cpu: "500m" }
            limits: { memory: "1Gi", cpu: "2" }
```

#### `backup-cronjob.yaml`

```yaml
# Automated daily backup to S3.
apiVersion: batch/v1
kind: CronJob
metadata:
  name: weaviate-backup
  namespace: vector-search
spec:
  schedule: "0 2 * * *"              # 02:00 UTC daily
  concurrencyPolicy: Forbid           # don't overlap
  jobTemplate:
    spec:
      template:
        spec:
          containers:
            - name: backup
              image: curlimages/curl:8.5.0
              command: ["/bin/sh", "-c"]
              args:
                - |
                  curl -X POST http://weaviate:8080/v1/backups/s3 \
                    -H "Authorization: Bearer ${API_KEY}" \
                    -H "Content-Type: application/json" \
                    -d "{\"id\": \"daily-$(date +%Y%m%d)\"}"
              env:
                - name: API_KEY
                  valueFrom:
                    secretKeyRef:
                      name: weaviate-secrets
                      key: admin-api-key
          restartPolicy: OnFailure
```

---

## Observability & Monitoring

### Prometheus Metrics Weaviate Exposes

```
# Object counts
weaviate_objects_total{class="Documents", shard="abc123"}

# Query latency
weaviate_query_duration_seconds_bucket{class="Documents", le="0.1"}

# Batch throughput
weaviate_batch_objects_total
weaviate_batch_duration_seconds

# HNSW index
weaviate_vector_index_size{class="Documents"}
weaviate_vector_index_maintenance_duration_seconds

# Raft
weaviate_raft_leader_changes_total
weaviate_raft_apply_duration_seconds

# System
weaviate_disk_used_bytes
weaviate_memory_used_bytes
```

### Alert Rules

```yaml
# Critical: Node down for > 2 minutes
- alert: WeaviateNodeDown
  expr: up{job="weaviate"} == 0
  for: 2m
  labels: { severity: critical }

# Warning: High query latency
- alert: WeaviateSlowQueries
  expr: histogram_quantile(0.95, rate(weaviate_query_duration_seconds_bucket[5m])) > 0.5
  for: 5m
  labels: { severity: warning }

# Critical: Raft leader instability
- alert: WeaviateLeaderFlapping
  expr: changes(weaviate_raft_leader_changes_total[10m]) > 3
  labels: { severity: critical }

# Warning: Disk filling up
- alert: WeaviateDiskFull
  expr: (weaviate_disk_used_bytes / weaviate_disk_total_bytes) > 0.8
  for: 10m
  labels: { severity: warning }
```

---

## Security

### Authentication

```
LOCAL DEV:
  AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED: 'true'
  → Anyone can read/write. No credentials needed.

PRODUCTION:
  AUTHENTICATION_APIKEY_ENABLED: 'true'
  AUTHENTICATION_APIKEY_ALLOWED_KEYS: 'key1,key2,key3'
  → Every request must include: Authorization: Bearer <key>
```

### Authorization (RBAC)

```
AUTHORIZATION_ADMINLIST_ENABLED: 'true'
AUTHORIZATION_ADMINLIST_USERS: 'admin@company.com'
AUTHORIZATION_ADMINLIST_READONLY_USERS: 'reader@company.com'

admin: can create/delete collections, insert/delete objects
reader: can only query, cannot modify anything
```

### Network Security

```
┌────────────────────────────────────────────────────────────────┐
│  EXTERNAL (Internet)                                           │
│    → Only reaches Ingress (HTTPS, port 443)                    │
│    → Rate limited, WAF protected                               │
│                                                                │
│  INTERNAL (K8s cluster)                                        │
│    → NetworkPolicy controls pod-to-pod traffic                 │
│    → Only search-service and ingestion-service reach Weaviate  │
│    → Gossip/Raft/Data ports only accessible by Weaviate pods   │
│                                                                │
│  STORAGE                                                       │
│    → Encrypted at rest (gp3-encrypted storage class)           │
│    → Encrypted in transit (TLS between all services)           │
└────────────────────────────────────────────────────────────────┘
```

---

## Backup & Disaster Recovery

### Backup Strategy

```
┌────────────────────────────────────────────────────────────────┐
│  TIER 1: Persistent Volumes (pod restart survival)             │
│    → Data survives container restarts                           │
│    → Lost if physical disk fails                               │
│                                                                │
│  TIER 2: Replication (node failure survival)                   │
│    → replication_factor=3                                      │
│    → Survives 2 simultaneous node failures                     │
│                                                                │
│  TIER 3: S3 Snapshots (region failure survival)                │
│    → Daily full backup to S3                                   │
│    → Cross-region replication on S3 bucket                     │
│    → Survives entire data center outage                        │
│                                                                │
│  TIER 4: Multi-region cluster (zero-downtime DR)               │
│    → Active-passive in another region                          │
│    → Async replication                                         │
│    → Failover in minutes                                       │
└────────────────────────────────────────────────────────────────┘
```

### Recovery Time

| Failure Type | Recovery Method | Downtime |
|---|---|---|
| Pod crash | K8s auto-restart | 10-30 seconds |
| Node failure (with replicas) | Traffic re-routed | 0 seconds |
| Node failure (no replicas) | Pod restart + volume reattach | 1-5 minutes |
| Disk corruption | Restore from S3 backup | 30-60 minutes |
| Entire region down | Failover to DR region | 5-15 minutes |

---

## Kubernetes Glossary

| Term | What It Is | Analogy |
|---|---|---|
| **Pod** | Smallest deployable unit (1+ containers) | A single server process |
| **StatefulSet** | Manages pods needing stable identity + storage | Database cluster manager |
| **Deployment** | Manages stateless pods | Web server fleet manager |
| **Service** | Stable network endpoint (virtual IP) | A phone number that rings multiple phones |
| **Headless Service** | DNS records per pod (no load balancing) | Direct phone numbers for each person |
| **Ingress** | Routes external HTTPS traffic into cluster | Building reception desk |
| **ConfigMap** | Non-secret configuration | A shared settings file |
| **Secret** | Encrypted sensitive data | A locked safe |
| **PersistentVolumeClaim** | Request for cloud disk | Renting a storage unit |
| **StorageClass** | Type of disk (SSD, HDD, encrypted) | Storage unit tier (climate-controlled, etc.) |
| **NetworkPolicy** | Firewall rules between pods | Office door access cards |
| **PodDisruptionBudget** | Min pods alive during maintenance | Minimum staff during shift change |
| **CronJob** | Scheduled task | Recurring calendar event |
| **Namespace** | Virtual cluster isolation | Separate floors in a building |
| **Liveness Probe** | "Are you alive?" check | Heart rate monitor |
| **Readiness Probe** | "Can you work?" check | "Ready to take calls?" status |
| **Affinity** | Where pods should be placed | Seating arrangement rules |
| **Anti-affinity** | Where pods should NOT be together | "Don't put all eggs in one basket" |
| **Resources (requests)** | Guaranteed minimum CPU/RAM | Employment contract minimum hours |
| **Resources (limits)** | Hard ceiling on CPU/RAM | "You cannot exceed this budget" |

---

## Summary: The Complete Request Flow

```
┌─────────┐
│  USER   │
└────┬────┘
     │ HTTPS
     ▼
┌─────────────┐
│  CDN / WAF  │  DDoS protection, edge caching
└─────┬───────┘
      │
      ▼
┌─────────────┐
│  INGRESS    │  TLS termination, rate limiting
└─────┬───────┘
      │
      ▼
┌─────────────┐
│  SERVICE    │  Load balances to healthy pods
│  (K8s)     │
└─────┬───────┘
      │
      ▼
┌─────────────┐
│ WEAVIATE    │  Coordinator node (any healthy pod)
│ NODE (pod)  │
└─────┬───────┘
      │
      ├──── Schema query? ──► RAFT LEADER (port 8300)
      │                        └── majority confirms
      │
      ├──── Vector search? ──► FAN OUT to all shards (port 7947)
      │                         ├── shard-0 on pod-0: local top-K
      │                         ├── shard-1 on pod-1: local top-K
      │                         ├── shard-2 on pod-2: local top-K
      │                         └── MERGE → global top-K → return
      │
      └──── Insert object? ──► HASH UUID → route to shard owner (port 7947)
                                └── shard owner writes to:
                                    ├── LSM tree (disk)
                                    ├── HNSW index (memory)
                                    ├── Inverted index (disk)
                                    └── Replicate to replica nodes
```

---

*This document covers the complete lifecycle of a Weaviate vector database cluster — from the distributed systems theory underpinning it, through local development, to full production deployment on Kubernetes.*
