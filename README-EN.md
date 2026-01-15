# Node ↔ Hub Sync Protocol (NHSP)

**Version:** 1.0  
**Status:** Draft  
**Author:** GLofter / Node-Hub Architecture  
**Target:** Standard data synchronization protocol for decentralized Node networks and aggregated Hub platforms

---

## Table of Contents

- [1. Background and Vision](#1-background-and-vision)
- [2. Protocol Goals and Principles](#2-protocol-goals-and-principles)
- [3. Data Models](#3-data-models)
- [4. API Specification](#4-api-specification)
- [5. Hub Synchronization Flow](#5-hub-synchronization-flow)
- [6. Example Implementation](#6-example-implementation)
- [7. Error Recovery and Rebuild](#7-error-recovery-and-rebuild)
- [8. Extension Capabilities](#8-extension-capabilities)
- [9. Architectural Significance](#9-architectural-significance)
- [10. Conclusion](#10-conclusion)

---

## 1. Background and Vision

In traditional platform architectures, all data is centralized in a single service.  
In the era of decentralized applications (DApps), data is returning to "personal nodes (Node)":

- Everyone runs their own Node
- Node has complete data sovereignty
- Applications no longer depend on a single center

But new problems arise:

> If everyone's data is in their own Node,  
> how can "discovery", "search", "recommendation", and "aggregation" be achieved?

This is where the Hub role emerges:

- Hub does not own data
- Hub only does indexing, aggregation, and distribution
- Hub connects multiple Nodes
- A Node can also be aggregated by multiple Hubs

NHSP aims to define a **standard Node ↔ Hub synchronization protocol** that enables:

- Decentralized data sovereignty
- Web2-level availability
- Web3-style composability
- Rebuildable, extensible, and evolvable network structures

In this model:

- **Node** = Data sovereignty unit
- **Hub** = Indexing and discovery layer
- **NHSP** = "HTTP + RSS + Git" for the decentralized world

---

## 2. Protocol Goals and Principles

### 2.1 Goals

NHSP defines a standardized Node ↔ Hub data synchronization protocol to address:

- Node as the source of data sovereignty
- Hub as a multi-Node aggregation and indexing layer
- Many-to-many relationships between Node and Hub
- Node data creation / modification / deletion
- Reliable synchronization and rebuild of Node data by Hub

### 2.2 Core Principles

1. **Node is the Source of Truth**
   - Hub never modifies Node data in reverse
   - Node has the final say on data

2. **Eventual Consistency**
   - Does not pursue strong consistency, allows brief delays
   - The system will eventually reach a consistent state

3. **Rebuildable**
   - Hub can rebuild a complete index from Node at any time
   - Node must ensure data traceability

4. **Idempotent**
   - Repeated synchronization has no side effects
   - Supports reconnection and retry

5. **Decoupled**
   - Node does not need to know Hub's internal structure
   - Hub does not need to know Node's business logic

---

## 3. Data Models

### 3.1 Record (Business Data)

```typescript
type Record = {
  id: string;              // Unique record identifier
  data: any;               // Business data (arbitrary structure)
  updatedAt: number;        // Unix timestamp (milliseconds)
  deleted?: boolean;       // Logical deletion marker
};
```

**Constraints:**

- `updatedAt` must be monotonically increasing
- Deletion uses soft delete (`deleted: true`)
- `id` is globally unique within Node

### 3.2 Event (Change Event)

Node maintains an append-only event log:

```typescript
type NodeEvent = {
  seq: number;                    // Sequence number, monotonically increasing
  type: "create" | "update" | "delete";
  recordId: string;               // Associated record ID
  snapshot: Record | null;        // Record snapshot (can be null for delete)
  ts: number;                     // Event timestamp
};
```

**Constraints:**

- `seq` is globally increasing within Node
- Events are never modified or rolled back
- Events are stored and transmitted in `seq` order

### 3.3 NodeSyncState (Hub Synchronization State)

Hub maintains synchronization state for each Node:

```typescript
type NodeSyncState = {
  nodeId: string;          // Node identifier
  lastSeq: number;         // Last synchronized event sequence number
  lastUpdatedAt: number;   // Last synchronized record update time
};
```

---

## 4. API Specification

Node must expose the following synchronization interfaces:

### 4.1 Snapshot API (Snapshot Pull)

**Endpoint:** `GET /sync/snapshot`

**Query Parameters:**

- `since` (number, optional): Unix timestamp (milliseconds), default 0

**Response:**

```json
{
  "records": [
    {
      "id": "record_001",
      "data": { /* business data */ },
      "updatedAt": 1700000000000,
      "deleted": false
    }
  ],
  "maxUpdatedAt": 1700000000000
}
```

**Semantics:**

- Returns all Records where `updatedAt > since`
- Includes deleted records (`deleted: true`)
- Used for Hub initialization or disaster recovery
- Returned records are sorted by `updatedAt` in ascending order

### 4.2 Event API (Event Stream)

**Endpoint:** `GET /sync/events`

**Query Parameters:**

- `since` (number, optional): Event sequence number, default 0
- `limit` (number, optional): Maximum number of events to return, default 100

**Response:**

```json
{
  "events": [
    {
      "seq": 1,
      "type": "create",
      "recordId": "record_001",
      "snapshot": {
        "id": "record_001",
        "data": { /* business data */ },
        "updatedAt": 1700000000000
      },
      "ts": 1700000000000
    }
  ],
  "maxSeq": 1024
}
```

**Semantics:**

- Returns events where `seq > since`
- Sorted by `seq` in ascending order
- Used for incremental synchronization
- `maxSeq` represents the current maximum sequence number of the Node

---

## 5. Hub Synchronization Flow

### 5.1 Initialization Flow

When Hub first connects to a Node:

1. Call `GET /sync/snapshot?since=0`
2. Batch upsert all records to local database
3. Save `lastUpdatedAt = maxUpdatedAt`
4. Initialize `lastSeq = 0`

**Pseudocode:**

```typescript
async function initializeNode(nodeUrl: string) {
  const response = await fetch(`${nodeUrl}/sync/snapshot?since=0`);
  const { records, maxUpdatedAt } = await response.json();
  
  // Batch import
  for (const record of records) {
    await db.upsert(record);
  }
  
  // Save synchronization state
  await saveSyncState({
    nodeId: nodeUrl,
    lastSeq: 0,
    lastUpdatedAt: maxUpdatedAt
  });
}
```

### 5.2 Incremental Synchronization Flow (Recommended)

Hub periodically (e.g., every minute) performs incremental synchronization:

1. Get Node's synchronization state
2. Call `GET /sync/events?since=lastSeq`
3. Apply each event in order
4. Update `lastSeq`

**Pseudocode:**

```typescript
async function syncNode(nodeUrl: string, state: NodeSyncState) {
  const response = await fetch(
    `${nodeUrl}/sync/events?since=${state.lastSeq}&limit=100`
  );
  const { events, maxSeq } = await response.json();
  
  for (const event of events) {
    await applyEvent(event);
    state.lastSeq = event.seq;
  }
  
  await saveSyncState(state);
}

function applyEvent(event: NodeEvent) {
  switch (event.type) {
    case "create":
    case "update":
      // Idempotent upsert
      return db.upsert(event.snapshot);
    case "delete":
      // Mark as deleted
      return db.markDeleted(event.recordId);
  }
}
```

**Event Application Rules:**

| type | Behavior |
|------|----------|
| `create` | upsert record |
| `update` | upsert record |
| `delete` | mark `record.deleted = true` |

All operations must be idempotent.

---

## 6. Example Implementation

### 6.1 Node Side (Express.js)

```typescript
// node.ts
import express from "express";

const app = express();
app.use(express.json());

// In-memory storage (should use database in production)
let records: Record<string, Record> = {};
let events: NodeEvent[] = [];
let seq = 0;

// Emit event
function emit(type: "create" | "update" | "delete", record: Record) {
  events.push({
    seq: ++seq,
    type,
    recordId: record.id,
    snapshot: type === "delete" ? null : record,
    ts: Date.now()
  });
}

// Create/update record
app.post("/record", (req, res) => {
  const record: Record = {
    ...req.body,
    updatedAt: Date.now()
  };
  
  const isNew = !records[record.id];
  records[record.id] = record;
  
  emit(isNew ? "create" : "update", record);
  res.json(record);
});

// Delete record
app.delete("/record/:id", (req, res) => {
  const record = records[req.params.id];
  if (record) {
    record.deleted = true;
    record.updatedAt = Date.now();
    emit("delete", record);
  }
  res.json({ success: true });
});

// Snapshot API
app.get("/sync/snapshot", (req, res) => {
  const since = Number(req.query.since || 0);
  const list = Object.values(records)
    .filter(r => r.updatedAt > since)
    .sort((a, b) => a.updatedAt - b.updatedAt);
  
  res.json({
    records: list,
    maxUpdatedAt: list.length > 0 
      ? Math.max(...list.map(r => r.updatedAt))
      : since
  });
});

// Event API
app.get("/sync/events", (req, res) => {
  const since = Number(req.query.since || 0);
  const limit = Number(req.query.limit || 100);
  const list = events
    .filter(e => e.seq > since)
    .slice(0, limit);
  
  res.json({
    events: list,
    maxSeq: seq
  });
});

app.listen(3001);
```

### 6.2 Hub Side (Synchronization Worker)

```typescript
// hub-sync-worker.ts
import { NodeSyncState } from "./types";

// Synchronize a single Node
async function syncNode(nodeUrl: string, state: NodeSyncState) {
  try {
    const response = await fetch(
      `${nodeUrl}/sync/events?since=${state.lastSeq}&limit=100`
    );
    
    if (!response.ok) {
      throw new Error(`HTTP ${response.status}`);
    }
    
    const { events, maxSeq } = await response.json();
    
    // Apply events in order
    for (const event of events) {
      await applyEvent(event);
      state.lastSeq = event.seq;
    }
    
    // Save synchronization state
    await saveSyncState(nodeUrl, state);
    
    return { success: true, processed: events.length };
  } catch (error) {
    console.error(`Failed to sync ${nodeUrl}:`, error);
    return { success: false, error };
  }
}

// Apply event
async function applyEvent(event: NodeEvent) {
  switch (event.type) {
    case "create":
    case "update":
      if (event.snapshot) {
        // Idempotent upsert
        await db.upsert({
          nodeId: event.nodeId,
          recordId: event.recordId,
          ...event.snapshot
        });
      }
      break;
      
    case "delete":
      // Mark as deleted
      await db.markDeleted(event.recordId);
      break;
  }
}

// Scheduled synchronization task
setInterval(async () => {
  const nodes = await getAllNodes();
  
  for (const node of nodes) {
    const state = await getSyncState(node.id);
    await syncNode(node.url, state);
  }
}, 60000); // Synchronize every minute
```

---

## 7. Error Recovery and Rebuild

### 7.1 Hub Rebuild Flow

Hub can discard local data and rebuild at any time:

```
snapshot → replay events → rebuild index
```

**Pseudocode:**

```typescript
async function rebuildNode(nodeUrl: string) {
  // 1. Get complete snapshot
  const snapshot = await fetch(`${nodeUrl}/sync/snapshot?since=0`);
  const { records } = await snapshot.json();
  
  // 2. Clear local data
  await db.clearNodeData(nodeUrl);
  
  // 3. Import snapshot
  for (const record of records) {
    await db.upsert(record);
  }
  
  // 4. Replay events (optional, for consistency assurance)
  const state = await getSyncState(nodeUrl);
  await syncNode(nodeUrl, { ...state, lastSeq: 0 });
}
```

### 7.2 Node Data Retention Requirements

Node must ensure:

- **Snapshot is always available**: Can recover through snapshot even if event stream is lost
- **Event Log retains at least a safety window**: Recommend retaining event logs for 7-30 days
- **Data is traceable**: `updatedAt` and `seq` must remain monotonically increasing

---

## 8. Extension Capabilities

The protocol allows the following extensions:

### 8.1 Authentication

```http
GET /sync/events?since=100
Authorization: Bearer <node-token>
```

### 8.2 Event Type Filtering

```http
GET /sync/events?since=100&types=create,update
```

### 8.3 Category/Shard Support

```http
GET /sync/events?since=100&category=photo
GET /sync/snapshot?since=0&category=album
```

### 8.4 Compression

```http
GET /sync/events?since=100
Accept-Encoding: gzip
```

---

## 9. Architectural Significance

This protocol abstracts the system as:

```
[ Node A ] ─┐
[ Node B ] ─┼─▶  NHSP  ─▶  [ Hub X ]
[ Node C ] ─┘                |
                              ├── Search
                              ├── Feed
                              └── Discovery
```

It enables:

- **Node becomes "personal data sovereignty node"**
- **Hub becomes "indexer of decentralized network"**
- **The entire system has:**
  - Web2 availability
  - Web3 sovereignty boundaries
  - Composable Blocklet / DApp forms

### 9.1 Data Sovereignty in Node

Node has complete control over data, Hub is just a "mirror" and "index".

### 9.2 Network Value in Hub

Hub provides network value such as search, recommendation, and discovery by aggregating multiple Nodes.

### 9.3 Protocol Binds Everything

NHSP, as the L0 protocol layer, enables seamless collaboration between different Nodes and Hubs.

### 9.4 Nodes are Composable

A Node can be aggregated by multiple Hubs simultaneously, and a Hub can aggregate multiple Nodes.

### 9.5 Network is Growable

New Nodes and Hubs can join the network at any time without modifying existing nodes.

---

## 10. Conclusion

NHSP is not a "synchronization interface", but a **minimal consensus layer** for decentralized networks:

- It does not dictate what you store
- It only dictates "how you let the world see you"

Every Node is a universe,  
Every Hub is a star map,  
And NHSP is the light between the stars.

---

## Appendix

### A. Reference Implementation

- [Node Side Implementation Example](#61-node-side-expressjs)
- [Hub Side Implementation Example](#62-hub-side-synchronization-worker)

### B. Protocol Version History

- **v1.0 (Draft)**: Initial version, defines core synchronization protocol

### C. Related Documentation

- GLofter Architecture Documentation
- Blocklet Development Guide
- Hub Network Integration Documentation

---

**Document Maintained by:** GLofter Team  
**Last Updated:** 2025-01-15
