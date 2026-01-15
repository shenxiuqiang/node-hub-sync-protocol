# Node ↔ Hub Sync Protocol (NHSP)

**Version:** 2.0  
**Status:** Draft  
**Author:** GLofter / Node-Hub Architecture  
**Target:** 去中心化 Node 网络 + 聚合型 Hub 的标准数据同步协议（支持分类分片与增量同步）

---

## 目录

- [1. 背景与愿景](#1-背景与愿景)
- [2. 协议目标与原则](#2-协议目标与原则)
- [3. 数据模型](#3-数据模型)
- [4. API 规范](#4-api-规范)
- [5. Hub 同步流程](#5-hub-同步流程)
- [6. 分类分片机制](#6-分类分片机制)
- [7. 增量同步优化](#7-增量同步优化)
- [8. 审核机制](#8-审核机制)
- [9. 示例实现](#9-示例实现)
- [10. 错误恢复与重建](#10-错误恢复与重建)
- [11. 扩展能力](#11-扩展能力)
- [12. 架构意义](#12-架构意义)
- [13. 结语](#13-结语)

---

## 1. 背景与愿景

在传统平台架构中，所有数据集中在一个中心服务中。  
在去中心化应用（DApp）时代，数据开始回归到"个人节点（Node）"：

- 每个人运行自己的 Node
- Node 拥有完整的数据主权
- 应用不再依赖单一中心

但新的问题随之出现：

> 如果每个人的数据都在自己的 Node 中，  
> 那么"发现"、"搜索"、"推荐"、"聚合"如何实现？

Hub 的角色由此诞生：

- Hub 不拥有数据
- Hub 只做索引、聚合与分发
- Hub 连接多个 Node
- 一个 Node 也可以被多个 Hub 聚合

NHSP v2.0 在 v1.0 基础上，引入了**分类分片机制**和**增量同步优化**，使系统具备：

- 去中心化的数据主权
- Web2 级别的可用性
- Web3 式的可组合性
- 可重建、可扩展、可演化的网络结构
- **最小化同步数据量**：只同步变更的分片
- **自动化同步**：无需用户手动选择数据

在这个模型中：

- **Node** = 数据主权单元
- **Hub** = 索引与发现层（含审核机制）
- **NHSP** = 去中心化世界的"HTTP + RSS + Git"

---

## 2. 协议目标与原则

### 2.1 目标

NHSP v2.0 定义了一种标准化的 Node ↔ Hub 数据同步协议，用于解决：

- Node 作为数据主权源头
- Hub 作为多 Node 聚合与索引层
- Node 与 Hub 之间的多对多关系
- Node 数据的新增 / 修改 / 删除
- Hub 对 Node 数据的可靠同步与重建
- **按分类自动同步所有数据**（无需用户选择）
- **最小化同步数据量**（只同步变更的分片）
- **Hub 端审核机制**（同步后审核才能展示）

### 2.2 核心原则

1. **Node 是权威源（Source of Truth）**
   - Hub 永远不反向修改 Node 数据
   - Node 拥有数据的最终决定权

2. **最终一致性（Eventual Consistency）**
   - 不追求强一致，允许短暂延迟
   - 系统最终会达到一致状态

3. **可重建（Rebuildable）**
   - Hub 可以随时从 Node 重新构建完整索引
   - Node 必须保证数据可追溯

4. **幂等（Idempotent）**
   - 重复同步不会产生副作用
   - 支持断线重连和重试

5. **解耦（Decoupled）**
   - Node 不需要知道 Hub 的内部结构
   - Hub 不需要知道 Node 的业务逻辑

6. **增量优化（Incremental Optimization）**
   - 只同步变更的数据分片
   - 通过 manifest 快速识别变更

7. **自动化同步（Automated Sync）**
   - Node 自动生成分类分片数据
   - Hub 自动拉取并审核

---

## 3. 数据模型

### 3.1 Record（业务数据）

```typescript
type Record = {
  id: string;              // 记录唯一标识
  category: string;         // 分类：'album' | 'photo' | 'photographer' | 'service' | 'exhibition'
  data: any;               // 业务数据（任意结构）
  updatedAt: number;        // Unix 时间戳（毫秒）
  deleted?: boolean;       // 逻辑删除标记
};
```

**约束：**

- `updatedAt` 必须单调递增
- 删除使用软删除（`deleted: true`）
- `id` 在 Node 内全局唯一
- `category` 用于数据分类和分片

### 3.2 Manifest（摘要信息）

Node 为每个分类维护一个 manifest，描述该分类的所有分片信息：

```typescript
type CategoryManifest = {
  category: string;         // 分类名称
  totalCount: number;      // 总记录数
  shardSize: number;       // 每个分片的记录数（固定值，如 100）
  shards: ShardInfo[];     // 分片列表
  updatedAt: number;       // Manifest 最后更新时间
};

type ShardInfo = {
  id: string;              // 分片 ID，格式：'{category}-{index}'
  index: number;           // 分片索引（从 0 开始）
  count: number;           // 当前分片的记录数
  hash: string;            // 分片 JSON 的 SHA-256 hash
  updatedAt: number;       // 分片最后更新时间
};

type GlobalManifest = {
  studioId: string;        // Studio/Node 标识
  generatedAt: number;     // 生成时间戳
  schemaVersion: number;    // Schema 版本（当前为 2）
  categories: Record<string, CategoryManifest>;
};
```

**约束：**

- 每个分类的 `shardSize` 固定（如 100）
- `hash` 基于分片 JSON 的完整内容计算
- 任何记录变更都会导致对应分片的 `hash` 和 `updatedAt` 更新

### 3.3 Shard JSON（分片数据）

每个分片对应一个 JSON 文件，包含该分片的所有记录：

```typescript
type ShardJSON = {
  category: string;         // 分类
  shardId: string;         // 分片 ID
  version: number;         // 分片版本号（每次变更递增）
  items: ShardItem[];      // 分片内的记录（支持增量模式）
};

// 增量模式：只包含变更的记录
type ShardItem = {
  id: string;              // 记录 ID
  op: "upsert" | "delete"; // 操作类型
  version: number;         // 记录版本号
  updatedAt: number;       // 更新时间
  data?: any;              // 记录数据（delete 时可为空）
};
```

**两种模式：**

1. **快照模式（Snapshot）**：`items` 包含分片内所有记录的完整数据
2. **增量模式（Delta）**：`items` 只包含变更的记录（推荐，减少传输量）

### 3.4 Event（变更事件）

Node 维护一个 append-only 的事件日志（兼容 v1.0）：

```typescript
type NodeEvent = {
  seq: number;                    // 序列号，单调递增
  type: "create" | "update" | "delete";
  recordId: string;               // 关联的记录 ID
  category: string;               // 记录分类
  snapshot: Record | null;        // 记录快照（delete 时可为 null）
  ts: number;                     // 事件时间戳
};
```

### 3.5 NodeSyncState（Hub 同步状态）

Hub 为每个 Node 维护同步状态：

```typescript
type NodeSyncState = {
  nodeId: string;          // Node 标识
  lastSeq: number;         // 最后同步的事件序列号
  lastUpdatedAt: number;   // 最后同步的记录更新时间
  manifestHash: string;    // 最后同步的 manifest hash
  categoryStates: Record<string, CategorySyncState>;
};

type CategorySyncState = {
  category: string;
  lastShardHashes: Record<string, string>; // shardId -> hash
  lastUpdatedAt: number;
};
```

---

## 4. API 规范

Node 必须暴露以下同步接口：

### 4.1 Manifest API（摘要信息）

**端点：** `GET /sync/manifest`

**响应：**

```json
{
  "studioId": "did:abt:xxx",
  "generatedAt": 1700000000000,
  "schemaVersion": 2,
  "categories": {
    "photo": {
      "category": "photo",
      "totalCount": 523,
      "shardSize": 100,
      "shards": [
        {
          "id": "photo-0001",
          "index": 0,
          "count": 100,
          "hash": "sha256:abcd1234...",
          "updatedAt": 1700000000000
        },
        {
          "id": "photo-0002",
          "index": 1,
          "count": 100,
          "hash": "sha256:efgh5678...",
          "updatedAt": 1700000001000
        }
      ],
      "updatedAt": 1700000001000
    }
  }
}
```

**语义：**

- 返回所有分类的 manifest 信息
- 用于 Hub 快速识别哪些分片需要同步
- Hub 通过对比本地 manifest 的 hash 判断分片是否变更

### 4.2 Shard API（分片数据拉取）

**端点：** `GET /sync/shard/:category/:shardId`

**路径参数：**

- `category`: 分类名称
- `shardId`: 分片 ID（格式：`{category}-{index}`）

**查询参数：**

- `mode` (string, 可选): `"snapshot"` 或 `"delta"`，默认 `"delta"`

**响应（Delta 模式）：**

```json
{
  "category": "photo",
  "shardId": "photo-0002",
  "version": 3,
  "items": [
    {
      "id": "photo_201",
      "op": "upsert",
      "version": 2,
      "updatedAt": 1700000001000,
      "data": {
        "title": "Sunset in Tokyo",
        "albumId": "album_10",
        "url": "https://cdn.example.com/photo_201.jpg"
      }
    },
    {
      "id": "photo_205",
      "op": "delete",
      "version": 1,
      "updatedAt": 1700000002000
    }
  ]
}
```

**响应（Snapshot 模式）：**

```json
{
  "category": "photo",
  "shardId": "photo-0002",
  "version": 3,
  "items": [
    {
      "id": "photo_201",
      "op": "upsert",
      "version": 2,
      "updatedAt": 1700000001000,
      "data": { /* 完整数据 */ }
    }
    // ... 包含分片内所有记录
  ]
}
```

**语义：**

- Delta 模式：只返回变更的记录，减少传输量
- Snapshot 模式：返回分片内所有记录的完整数据
- Hub 根据 `op` 字段决定是 upsert 还是 delete

### 4.3 Snapshot API（快照拉取，兼容 v1.0）

**端点：** `GET /sync/snapshot`

**查询参数：**

- `since` (number, 可选): Unix 时间戳（毫秒），默认 0
- `category` (string, 可选): 分类过滤

**响应：** 同 v1.0

### 4.4 Event API（事件流，兼容 v1.0）

**端点：** `GET /sync/events`

**查询参数：**

- `since` (number, 可选): 事件序列号，默认 0
- `limit` (number, 可选): 返回事件数量上限，默认 100
- `category` (string, 可选): 分类过滤

**响应：** 同 v1.0，但 Event 包含 `category` 字段

---

## 5. Hub 同步流程

### 5.1 初始化流程

当 Hub 首次连接一个 Node 时：

1. 调用 `GET /sync/manifest` 获取全局 manifest
2. 对比本地 manifest（如果存在），识别需要同步的分片
3. 对于每个需要同步的分片，调用 `GET /sync/shard/:category/:shardId`
4. 批量导入分片数据到本地数据库（标记为"待审核"状态）
5. 保存 manifest 和同步状态

**伪代码：**

```typescript
async function initializeNode(nodeUrl: string) {
  // 1. 获取 manifest
  const manifestResponse = await fetch(`${nodeUrl}/sync/manifest`);
  const manifest = await manifestResponse.json();
  
  // 2. 获取本地 manifest（如果存在）
  const localManifest = await getLocalManifest(nodeUrl);
  
  // 3. 识别需要同步的分片
  const shardsToSync = diffManifests(manifest, localManifest);
  
  // 4. 同步每个分片
  for (const shardInfo of shardsToSync) {
    const shardResponse = await fetch(
      `${nodeUrl}/sync/shard/${shardInfo.category}/${shardInfo.id}?mode=snapshot`
    );
    const shardData = await shardResponse.json();
    
    // 5. 导入数据（标记为待审核）
    await importShardData(nodeUrl, shardData, { status: 'pending_review' });
  }
  
  // 6. 保存 manifest
  await saveManifest(nodeUrl, manifest);
}
```

### 5.2 增量同步流程（推荐）

Hub 定期（如每分钟）执行增量同步：

1. 调用 `GET /sync/manifest` 获取最新 manifest
2. 对比本地 manifest，识别 hash 变更的分片
3. 只拉取变更的分片数据（Delta 模式）
4. 应用变更到本地数据库（标记为"待审核"）
5. 更新本地 manifest

**伪代码：**

```typescript
async function syncNode(nodeUrl: string, state: NodeSyncState) {
  // 1. 获取最新 manifest
  const manifestResponse = await fetch(`${nodeUrl}/sync/manifest`);
  const remoteManifest = await manifestResponse.json();
  
  // 2. 获取本地 manifest
  const localManifest = await getLocalManifest(nodeUrl);
  
  // 3. 识别变更的分片
  const changedShards = findChangedShards(remoteManifest, localManifest);
  
  // 4. 同步变更的分片
  for (const shardInfo of changedShards) {
    const shardResponse = await fetch(
      `${nodeUrl}/sync/shard/${shardInfo.category}/${shardInfo.id}?mode=delta`
    );
    const shardData = await shardResponse.json();
    
    // 5. 应用变更（Delta 模式）
    await applyShardDelta(nodeUrl, shardData, { status: 'pending_review' });
  }
  
  // 6. 更新 manifest
  await saveManifest(nodeUrl, remoteManifest);
}

async function applyShardDelta(nodeUrl: string, shardData: ShardJSON, options: { status: string }) {
  for (const item of shardData.items) {
    if (item.op === 'delete') {
      await db.markDeleted(nodeUrl, item.id);
    } else if (item.op === 'upsert' && item.data) {
      await db.upsert({
        nodeId: nodeUrl,
        category: shardData.category,
        recordId: item.id,
        ...item.data,
        status: options.status, // 标记为待审核
        syncedAt: Date.now()
      });
    }
  }
}
```

### 5.3 同步优化示例

**场景：Node 新增一张照片**

假设：
- `photo` 分类有 523 张照片
- 新增的照片落在 `photo-0006` 分片（包含 photo_501 ~ photo_600）

**同步过程：**

1. Hub 调用 `GET /sync/manifest`
2. 发现 `photo-0006` 的 hash 变更
3. Hub 调用 `GET /sync/shard/photo/photo-0006?mode=delta`
4. Node 返回只包含新增照片的 JSON（约 1KB）
5. Hub 应用变更，标记为"待审核"

**传输量对比：**

- v1.0 方式：需要传输所有 523 张照片的事件（约 500KB+）
- v2.0 方式：只传输 1 个分片的 delta（约 1KB）

---

## 6. 分类分片机制

### 6.1 分类定义

Node 支持以下数据分类：

- `album`: 相册
- `photo`: 照片
- `photographer`: 摄影师
- `service`: 服务
- `exhibition`: 展览

每个分类独立维护 manifest 和分片。

### 6.2 分片规则

**分片大小：**

- 固定值：每个分片最多 100 条记录
- 可配置：Node 可以在 manifest 中声明 `shardSize`

**分片 ID 格式：**

```
{category}-{index}
```

例如：
- `photo-0001`：photo 分类的第 1 个分片（索引 0）
- `photo-0002`：photo 分类的第 2 个分片（索引 1）
- `album-0001`：album 分类的第 1 个分片（索引 0）

**分片分配规则：**

- 记录按 `id` 或 `updatedAt` 排序
- 每 100 条记录分配到一个分片
- 最后一个分片可能少于 100 条

### 6.3 Manifest 生成

Node 在以下情况更新 manifest：

1. 任何记录的新增、修改、删除
2. 分片数量变化（记录数超过当前分片容量）
3. 定期刷新（如每小时）

**生成流程：**

```typescript
function generateManifest(category: string): CategoryManifest {
  const records = getRecordsByCategory(category);
  const shardSize = 100;
  const shards: ShardInfo[] = [];
  
  // 按 updatedAt 排序
  const sortedRecords = records.sort((a, b) => a.updatedAt - b.updatedAt);
  
  // 分片
  for (let i = 0; i < sortedRecords.length; i += shardSize) {
    const shardRecords = sortedRecords.slice(i, i + shardSize);
    const shardIndex = Math.floor(i / shardSize);
    const shardId = `${category}-${String(shardIndex + 1).padStart(4, '0')}`;
    
    // 生成分片 JSON 并计算 hash
    const shardJSON = generateShardJSON(category, shardId, shardRecords);
    const hash = sha256(JSON.stringify(shardJSON));
    
    shards.push({
      id: shardId,
      index: shardIndex,
      count: shardRecords.length,
      hash,
      updatedAt: Math.max(...shardRecords.map(r => r.updatedAt))
    });
  }
  
  return {
    category,
    totalCount: records.length,
    shardSize,
    shards,
    updatedAt: Date.now()
  };
}
```

---

## 7. 增量同步优化

### 7.1 Delta 模式实现

Node 在生成分片 JSON 时，可以选择两种模式：

**快照模式（Snapshot）：**

```typescript
// 包含分片内所有记录的完整数据
const shardJSON: ShardJSON = {
  category: "photo",
  shardId: "photo-0002",
  version: 3,
  items: [
    { id: "photo_201", op: "upsert", version: 2, updatedAt: 1700000001000, data: { /* 完整数据 */ } },
    { id: "photo_202", op: "upsert", version: 1, updatedAt: 1700000002000, data: { /* 完整数据 */ } },
    // ... 所有 100 条记录
  ]
};
```

**增量模式（Delta，推荐）：**

```typescript
// 只包含变更的记录
const shardJSON: ShardJSON = {
  category: "photo",
  shardId: "photo-0002",
  version: 3,
  items: [
    { id: "photo_201", op: "upsert", version: 2, updatedAt: 1700000001000, data: { /* 只包含变更字段或完整数据 */ } },
    { id: "photo_205", op: "delete", version: 1, updatedAt: 1700000003000 }
  ]
};
```

**Delta 模式的优势：**

- 新增 1 条记录：只传输 1 条（约 1KB）
- 修改 1 条记录：只传输 1 条（约 1KB）
- 删除 1 条记录：只传输删除标记（约 100B）

### 7.2 Hash 计算

分片的 hash 基于**完整分片的最终状态**计算：

```typescript
function calculateShardHash(category: string, shardId: string): string {
  // 1. 获取分片内所有记录的完整状态
  const records = getShardRecords(category, shardId);
  
  // 2. 按 id 排序（确保一致性）
  const sortedRecords = records.sort((a, b) => a.id.localeCompare(b.id));
  
  // 3. 生成完整 JSON
  const shardJSON = {
    category,
    shardId,
    items: sortedRecords.map(r => ({
      id: r.id,
      data: r.data,
      updatedAt: r.updatedAt,
      deleted: r.deleted
    }))
  };
  
  // 4. 计算 SHA-256
  return sha256(JSON.stringify(shardJSON));
}
```

**重要：** Hash 必须基于完整状态，即使 Delta JSON 只包含变更记录。

### 7.3 同步策略选择

Hub 可以根据情况选择同步策略：

1. **首次同步**：使用 Snapshot 模式，获取完整数据
2. **增量同步**：使用 Delta 模式，只获取变更
3. **数据修复**：使用 Snapshot 模式，重建分片

---

## 8. 审核机制

### 8.1 审核流程

Hub 端实现审核机制，确保同步的数据经过审核后才能展示：

```
Node 同步数据 → Hub 入库（pending_review） → 审核通过（approved） → 展示
                                    ↓
                              审核拒绝（rejected）
```

### 8.2 数据状态

Hub 端的数据记录包含审核状态：

```typescript
type HubRecord = {
  nodeId: string;
  recordId: string;
  category: string;
  data: any;
  status: 'pending_review' | 'approved' | 'rejected';
  syncedAt: number;
  reviewedAt?: number;
  reviewerDid?: string;
  reviewNote?: string;
};
```

### 8.3 审核 API（Hub 端）

Hub 提供审核接口（不在 NHSP 协议范围内，但建议实现）：

```typescript
// POST /api/hub/review/:nodeId/:recordId
{
  "status": "approved" | "rejected",
  "note": "审核备注"
}
```

### 8.4 审核策略

Hub 可以实现不同的审核策略：

1. **自动审核**：基于规则自动通过（如白名单 Node）
2. **人工审核**：管理员手动审核
3. **混合模式**：部分自动，部分人工

---

## 9. 示例实现

### 9.1 Node 侧：Manifest 生成

```typescript
// node-manifest-service.ts
import crypto from 'crypto';

function generateGlobalManifest(): GlobalManifest {
  const categories = ['album', 'photo', 'photographer', 'service', 'exhibition'];
  const categoryManifests: Record<string, CategoryManifest> = {};
  
  for (const category of categories) {
    categoryManifests[category] = generateCategoryManifest(category);
  }
  
  return {
    studioId: env.appId,
    generatedAt: Date.now(),
    schemaVersion: 2,
    categories: categoryManifests
  };
}

function generateCategoryManifest(category: string): CategoryManifest {
  const records = await db.getRecordsByCategory(category);
  const shardSize = 100;
  const shards: ShardInfo[] = [];
  
  // 按 updatedAt 排序
  const sortedRecords = records.sort((a, b) => a.updatedAt - b.updatedAt);
  
  // 分片
  for (let i = 0; i < sortedRecords.length; i += shardSize) {
    const shardRecords = sortedRecords.slice(i, i + shardSize);
    const shardIndex = Math.floor(i / shardSize);
    const shardId = `${category}-${String(shardIndex + 1).padStart(4, '0')}`;
    
    // 计算 hash
    const hash = calculateShardHash(category, shardId, shardRecords);
    
    shards.push({
      id: shardId,
      index: shardIndex,
      count: shardRecords.length,
      hash,
      updatedAt: shardRecords.length > 0 
        ? Math.max(...shardRecords.map(r => r.updatedAt))
        : 0
    });
  }
  
  return {
    category,
    totalCount: records.length,
    shardSize,
    shards,
    updatedAt: Date.now()
  };
}

function calculateShardHash(category: string, shardId: string, records: Record[]): string {
  const sortedRecords = records.sort((a, b) => a.id.localeCompare(b.id));
  const shardJSON = {
    category,
    shardId,
    items: sortedRecords.map(r => ({
      id: r.id,
      data: r.data,
      updatedAt: r.updatedAt,
      deleted: r.deleted || false
    }))
  };
  
  const jsonString = JSON.stringify(shardJSON);
  return crypto.createHash('sha256').update(jsonString).digest('hex');
}
```

### 9.2 Node 侧：Shard API 实现

```typescript
// node-sync-routes.ts
app.get('/sync/manifest', async (req, res) => {
  const manifest = await generateGlobalManifest();
  res.json(manifest);
});

app.get('/sync/shard/:category/:shardId', async (req, res) => {
  const { category, shardId } = req.params;
  const mode = req.query.mode || 'delta';
  
  const shardData = await generateShardJSON(category, shardId, mode);
  res.json(shardData);
});

async function generateShardJSON(
  category: string, 
  shardId: string, 
  mode: 'snapshot' | 'delta'
): Promise<ShardJSON> {
  // 解析 shardId 获取索引
  const match = shardId.match(/^(.+)-(\d+)$/);
  if (!match) throw new Error('Invalid shardId');
  
  const [, cat, indexStr] = match;
  const index = parseInt(indexStr, 10) - 1;
  const shardSize = 100;
  
  // 获取分片记录
  const allRecords = await db.getRecordsByCategory(category);
  const sortedRecords = allRecords.sort((a, b) => a.updatedAt - b.updatedAt);
  const shardRecords = sortedRecords.slice(index * shardSize, (index + 1) * shardSize);
  
  if (mode === 'snapshot') {
    // 快照模式：返回所有记录
    return {
      category,
      shardId,
      version: await getShardVersion(shardId),
      items: shardRecords.map(r => ({
        id: r.id,
        op: r.deleted ? 'delete' : 'upsert',
        version: r.version || 1,
        updatedAt: r.updatedAt,
        data: r.deleted ? undefined : r.data
      }))
    };
  } else {
    // Delta 模式：只返回变更的记录
    const lastSyncState = await getLastSyncState(shardId);
    const changedRecords = shardRecords.filter(r => {
      if (!lastSyncState) return true; // 首次同步，返回所有
      const lastRecord = lastSyncState.records[r.id];
      return !lastRecord || lastRecord.updatedAt < r.updatedAt;
    });
    
    return {
      category,
      shardId,
      version: await getShardVersion(shardId),
      items: changedRecords.map(r => ({
        id: r.id,
        op: r.deleted ? 'delete' : 'upsert',
        version: r.version || 1,
        updatedAt: r.updatedAt,
        data: r.deleted ? undefined : r.data
      }))
    };
  }
}
```

### 9.3 Hub 侧：增量同步实现

```typescript
// hub-sync-service.ts
async function syncNodeWithManifest(nodeUrl: string) {
  // 1. 获取远程 manifest
  const remoteManifest = await fetch(`${nodeUrl}/sync/manifest`).then(r => r.json());
  
  // 2. 获取本地 manifest
  const localManifest = await getLocalManifest(nodeUrl);
  
  // 3. 对比 manifest，找出变更的分片
  const changedShards = findChangedShards(remoteManifest, localManifest);
  
  console.log(`Found ${changedShards.length} changed shards`);
  
  // 4. 同步每个变更的分片
  for (const shardInfo of changedShards) {
    await syncShard(nodeUrl, shardInfo);
  }
  
  // 5. 更新本地 manifest
  await saveLocalManifest(nodeUrl, remoteManifest);
}

function findChangedShards(
  remote: GlobalManifest, 
  local: GlobalManifest | null
): ShardInfo[] {
  const changed: ShardInfo[] = [];
  
  for (const [category, remoteCategoryManifest] of Object.entries(remote.categories)) {
    const localCategoryManifest = local?.categories[category];
    
    if (!localCategoryManifest) {
      // 新分类，所有分片都需要同步
      changed.push(...remoteCategoryManifest.shards);
      continue;
    }
    
    // 对比每个分片
    for (const remoteShard of remoteCategoryManifest.shards) {
      const localShard = localCategoryManifest.shards.find(s => s.id === remoteShard.id);
      
      if (!localShard || localShard.hash !== remoteShard.hash) {
        // 分片不存在或 hash 不同，需要同步
        changed.push(remoteShard);
      }
    }
    
    // 检查是否有删除的分片
    for (const localShard of localCategoryManifest.shards) {
      const remoteShard = remoteCategoryManifest.shards.find(s => s.id === localShard.id);
      if (!remoteShard) {
        // 分片被删除，需要清理
        await db.deleteShard(nodeUrl, localShard.id);
      }
    }
  }
  
  return changed;
}

async function syncShard(nodeUrl: string, shardInfo: ShardInfo) {
  const shardResponse = await fetch(
    `${nodeUrl}/sync/shard/${shardInfo.category}/${shardInfo.id}?mode=delta`
  );
  const shardData: ShardJSON = await shardResponse.json();
  
  // 应用变更
  for (const item of shardData.items) {
    if (item.op === 'delete') {
      await db.markDeleted(nodeUrl, item.id);
    } else if (item.op === 'upsert' && item.data) {
      await db.upsert({
        nodeId: nodeUrl,
        category: shardData.category,
        recordId: item.id,
        ...item.data,
        status: 'pending_review', // 标记为待审核
        syncedAt: Date.now()
      });
    }
  }
  
  // 更新分片 hash
  await db.updateShardHash(nodeUrl, shardInfo.id, shardInfo.hash);
}
```

---

## 10. 错误恢复与重建

### 10.1 Hub 重建流程

Hub 可随时丢弃本地数据并重新执行：

```
manifest → sync changed shards → rebuild index → review
```

**伪代码：**

```typescript
async function rebuildNode(nodeUrl: string) {
  // 1. 获取 manifest
  const manifest = await fetch(`${nodeUrl}/sync/manifest`).then(r => r.json());
  
  // 2. 清空本地数据
  await db.clearNodeData(nodeUrl);
  
  // 3. 同步所有分片（使用 snapshot 模式）
  for (const categoryManifest of Object.values(manifest.categories)) {
    for (const shardInfo of categoryManifest.shards) {
      const shardResponse = await fetch(
        `${nodeUrl}/sync/shard/${shardInfo.category}/${shardInfo.id}?mode=snapshot`
      );
      const shardData = await shardResponse.json();
      
      await importShardData(nodeUrl, shardData, { status: 'pending_review' });
    }
  }
  
  // 4. 保存 manifest
  await saveLocalManifest(nodeUrl, manifest);
}
```

### 10.2 Node 数据保留要求

Node 必须保证：

- **Manifest 永远可用**：即使分片数据丢失，也能通过 manifest 重建
- **分片数据可追溯**：每个分片的版本号和 hash 必须准确
- **数据可重建**：`updatedAt` 和 `seq` 必须保持单调递增

---

## 11. 扩展能力

协议允许以下扩展：

### 11.1 鉴权

```http
GET /sync/manifest
Authorization: Bearer <node-token>
```

### 11.2 分类过滤

```http
GET /sync/manifest?categories=photo,album
```

### 11.3 压缩传输

```http
GET /sync/shard/photo/photo-0001
Accept-Encoding: gzip
```

### 11.4 批量拉取

```http
POST /sync/shard/batch
Content-Type: application/json
{
  "shards": [
    { "category": "photo", "shardId": "photo-0001" },
    { "category": "photo", "shardId": "photo-0002" }
  ]
}
```

### 11.5 WebSocket 推送（未来方向）

```typescript
// Node 主动推送 manifest 变更
ws.send({
  type: 'manifest_updated',
  category: 'photo',
  changedShards: ['photo-0002', 'photo-0003']
});
```

---

## 12. 架构意义

该协议将系统抽象为：

```
[ Node A ] ─┐
[ Node B ] ─┼─▶  NHSP v2.0  ─▶  [ Hub X ]
[ Node C ] ─┘    (Manifest +      |
                  Shard-based)     ├── Search (approved only)
                                   ├── Feed (approved only)
                                   └── Discovery (approved only)
```

### 12.1 v2.0 的核心改进

1. **最小化同步数据量**
   - 通过 manifest diff 只同步变更的分片
   - Delta 模式进一步减少传输量

2. **自动化同步**
   - Node 自动生成分类分片
   - Hub 自动识别并同步变更

3. **审核机制**
   - 同步的数据默认待审核
   - 审核通过后才能展示

4. **向后兼容**
   - 保留 v1.0 的 Snapshot 和 Event API
   - 支持渐进式迁移

### 12.2 数据主权在 Node

Node 拥有数据的完整控制权，Hub 只是"镜像"和"索引"。

### 12.3 网络价值在 Hub

Hub 通过聚合多个 Node，提供搜索、推荐、发现等网络价值。

### 12.4 协议粘合一切

NHSP v2.0 作为 L0 协议层，使不同 Node 和 Hub 可以无缝协作。

### 12.5 节点可组合

一个 Node 可以同时被多个 Hub 聚合，一个 Hub 可以聚合多个 Node。

### 12.6 网络可生长

新的 Node 和 Hub 可以随时加入网络，无需修改现有节点。

---

## 13. 结语

NHSP v2.0 在 v1.0 基础上，引入了**分类分片机制**和**增量同步优化**，使系统在保持去中心化数据主权的同时，实现了：

- **最小化同步数据量**：只同步变更的分片
- **自动化同步流程**：无需用户手动选择
- **审核保障机制**：确保数据质量

NHSP 不是一个"同步接口"，而是一个去中心化网络的**最小共识层**：

- 它不规定你存什么
- 只规定你"如何让世界看到你"

每一个 Node 都是一个宇宙，  
每一个 Hub 都是一张星图，  
而 NHSP，是星际之间的光。

---

## 附录

### A. 参考实现

- [Node 侧 Manifest 生成](#91-node-侧manifest-生成)
- [Node 侧 Shard API 实现](#92-node-侧shard-api-实现)
- [Hub 侧增量同步实现](#93-hub-侧增量同步实现)

### B. 协议版本历史

- **v1.0 (Draft)**: 初始版本，定义核心同步协议（Snapshot + Event）
- **v2.0 (Draft)**: 引入分类分片机制和增量同步优化

### C. 迁移指南

**从 v1.0 迁移到 v2.0：**

1. Node 端：实现 Manifest 和 Shard API
2. Hub 端：实现 manifest diff 逻辑
3. 逐步切换：可以先同时支持 v1.0 和 v2.0 API

### D. 相关文档

- GLofter 架构文档
- Blocklet 开发指南
- Hub Network 集成文档
- [NHSP v1.0 文档](./Node-Hub-Sync-Protocol-V1.md)

---

**文档维护：** GLofter Team  
**最后更新：** 2025-01-15
