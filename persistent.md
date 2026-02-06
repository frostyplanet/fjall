# 持久化机制分析

## 概述
Fjall 通过利用共享的预写日志（Write-Ahead Log, WAL/Journal）和全局序列号系统，实现了跨多个 keyspace（Tree/Deep Column Family）的原子批写入能力。这确保了一批操作要么完全持久化可见，要么完全不生效，严格遵守 ACID 属性（原子性、一致性、隔离性、持久性）。

## 组件架构

### 1. Journal (WAL)
- **角色**: 持久性和原子性的唯一真理来源。
- **结构**: 操作日志。每个批次由 `Start` 和 `End` 标记封装。
- **共享**: 所有 Keyspace 共享同一个活动的 Journal 文件。

### 2. Sequence Number (SeqNo)
- 由 `SequenceNumberCounter` 管理的全局单调递增 64 位整数 (`u64`)。
- 唯一标识一个写入批次。
- 用于 Memtable 和磁盘 SSTable 中的 MVCC（多版本并发控制）。

### 3. Keyspace (Memtable)
- 每个 Keyspace (索引) 作为一个独立的 LSM-tree，拥有自己活跃的 Memtable。
- Memtable 存储 `(Key, Value, SeqNo)` 元组。

## 原子批提交流程 (Atomic Batch Commit Flow)

`WriteBatch::commit` 过程通过以下步骤确保原子性，严格遵循 **WAL First** 原则。
> 参考代码位置: `src/batch/mod.rs` 中的 `WriteBatch::commit` 方法。

**NOTE**: 这里的缺点是一把大锁，假如配置了 SyncAll 模式，为了保证 seqNo 连续, 在 journal 写入 & memtable插入之前，其他写入并发受阻。 这里实现并不如 rocksdb。即使 配置了 PersistMode::Buffer模式, journal 的锁也会包含跳表的锁，所以跳表的无锁设计没什么意义。

1.  **获取写入锁 (Acquire Writer Lock)**:
    - 线程获取 `JournalWriter` 的互斥锁。这将所有写入批次序列化到 WAL，建立严格的顺序。
    - *注意*: 这是一个全局锁，防止并发 WAL 写入。

2.  **分配序列号 (Assign Sequence Number)**:
    - 从全局计数器分配一个新的 `BatchSeqNo`。

3.  **写入 WAL (Write to WAL)**:
    - **Header**: 写入 `BatchStart(ItemCount, SeqNo)`。
    - **Body**: 遍历批次中的所有条目，写入 `Entry::Item`。
    - **Footer**: 写入 `BatchEnd(Checksum)`。
    - **持久化**: 根据 `durability` 选项（如 `SyncAll`），调用 `fsync` 确保数据落盘。
    - **关键点**: 此时数据尚未进入 Memtable。如果此时崩溃，Journal 中已存在完整记录，重启时可恢复；如果在 `BatchEnd` 前崩溃，记录不完整，重启时会被截断丢弃。

4.  **应用到 Memtables (Apply to Memtables)**:
    - 再次遍历批次条目。
    - 对于每个条目，使用分配的 `BatchSeqNo` 将其插入到相应 Keyspace 的 Memtable 中。
    - *注意*: 这发生在内存中。由于 WAL 已经写入，这些更改是持久的。

5.  **发布序列号 (Publish Sequence Number)**:
    - 更新 `SnapshotTracker` 以发布 `BatchSeqNo`。
    - 这使得新数据对以后的读取者可见（在此点之后创建的 Snapshot 将看到新的 SeqNo）。

6.  **释放锁 (Release Lock)**:
    - 释放 `JournalWriter` 锁，允许下一个批次继续。

7.  **提交后维护 (Post-Commit Maintenance)**:
    - 检查受影响 Keyspace 的 Memtable 大小限制。
    - 如果需要，触发旋转/刷盘或背压（在全局临界区之外）。

## 数据结构参考

### WAL 条目格式
```rust
enum Entry {
    Start { item_count: u32, seqno: u64 },
    // 后跟 N 个原始条目
    End(checksum: u64)
}
```

### 批处理逻辑 (`src/batch/mod.rs`)
关键的原子性逻辑位于 `WriteBatch::commit` 中，与 `db.supervisor.journal` 交互。

## 与 RocksDB 的比较
Fjall 的设计与 RocksDB 的默认通用写入路径紧密一致：
- **RocksDB**: 使用 `WriteBatch` 序列化到 WAL。它还支持 `Group Commit`（流水线化多个写入者）以提高吞吐量，而 Fjall 当前的实现（据观察）似乎使用简单的互斥锁序列化。
- **序列号**: 两者都使用全局序列号进行 MVCC。
- **WAL 共享**: 两者都在列族（Column Families）之间共享 WAL，以确保原子恢复。

## 事务实现与 MVCC 原理 (初学者指南)

为了让初学者更好地理解，本节详细介绍 Fjall (以及类似的 RocksDB/LevelDB) 如何实现**多版本并发控制 (MVCC)** 和**快照隔离 (Snapshot Isolation)**。

### 1. 核心概念：什么是 MVCC？
在传统数据库中，为了防止读写冲突，通常需要加锁。这意味着当有人在写数据时，其他人不能读。
**MVCC (Multi-Version Concurrency Control)** 允许我们通过保存数据的**多个历史版本**来解决这个问题。
- **写操作**：不覆盖旧数据，而是追加一条带有新 `SeqNo`（序列号）的新数据。
- **读操作**：根据读取的时间点（Snapshot），选择性地只看该时间点之前的数据。

**结果**：读不阻塞写，写不阻塞读。

### 2. 快照 (Snapshot) 是什么？
在 Fjall 中，`Snapshot` 并不是物理上把所有数据复制一份，它本质上只是一个数字：**序列号 (SeqNo)**。

- 当你创建一个 Snapshot 时，系统记录下当前的全局最大 `SeqNo`（例如 100）。
- 当你在这个 Snapshot 中读取 `Key="A"` 时，系统会查找 `Key="A"` 的所有版本中，`SeqNo <= 100` 的最新那个版本。
- 即使现在系统已经写到了 `SeqNo = 200`，你的 Snapshot 依然只能看到 100 之前的数据。

### 3. 事务隔离级别：快照隔离 (Snapshot Isolation)
Fjall 的事务提供**快照隔离**级别。这是一种比“可重复读”更强的隔离级别。
它保证：
- **一致性视图**：事务开始时看到的数据状态，在事务执行过程中始终保持不变。
- **写冲突检测**：如果两个并发事务试图修改同一个 Key，只有一个能成功提交，另一个会失败（回滚）。

### 4. 事务提交流程 (乐观锁实现 - Optimistic Concurrency Control)
Fjall 使用乐观锁。这意味着在事务执行期间不加锁，只有在提交时才检查冲突。

#### 步骤 1: 开启事务
- 记录当前全局 `SeqNo` 作为事务的 `SnapshotSeqNo`。
- 创建本地缓存 (`ReadSet` 和 `WriteSet`)。

#### 步骤 2: 执行操作
- **读 (Get)**:
    1. 先查本地 `WriteSet` (读己之写)。
    2. 再查数据库，但限制只能看 `SeqNo <= SnapshotSeqNo` 的版本。
    3. 将读取的 Key 加入 `ReadSet`。
- **写 (Put)**:
    1. 将数据暂存到本地 `WriteSet`。
    2. **不**立即写入数据库，因此不会阻塞其他人。

#### 步骤 3: 提交 (Commit) - 关键点
当调用 `commit()` 时，系统执行以下检查：

1.  **加锁**: 获取全局提交锁。
2.  **验证 (Validation)**:
    - 检查自事务开启 (`SnapshotSeqNo`) 以来，是否有其他事务已经提交了对 `ReadSet` 或 `WriteSet` 中 Key 的修改。
    - 如果发现冲突（例如：我看的时候 Key=A 是 1，但我提交时有人把它改成了 2），则**提交失败**。
3.  **写入**:
    - 如果验证通过，将 `WriteSet` 中的数据打包成一个 `WriteBatch`。
    - 走前文所述的 [原子批提交流程](#原子批提交流程-atomic-batch-commit-flow) 写入 WAL 和 Memtable。
4.  **解锁**: 释放锁。

### 总结
Fjall 通过以下机制达成 MVCC：
1.  **追加写**: 总是产生新版本。
2.  **SeqNo**: 给每个版本打时间戳。
3.  **Snapshot**: 读操作携带的时间戳过滤器。
4.  **Conflict Manager**: 提交时的冲突裁判。

## Snapshot 机制详解

Fjall 的 Snapshot 机制旨在保证数据的读取一致性，并防止正在被使用的数据被垃圾回收（Garbage Collection, GC）。该机制主要由 `SnapshotNonce` 和 `SnapshotTracker` 两个核心组件协同工作。

### 1. SnapshotNonce
`SnapshotNonce` 是一个轻量级的 RAII (Resource Acquisition Is Initialization) 句柄，代表了数据库在特定时间点（即特定的 `SeqNo`）的一个快照引用。

*   **生命周期管理**: 当 `SnapshotNonce` 被创建时，它会在 `SnapshotTracker` 中注册该 `SeqNo`。当它离开作用域被 `drop` 时，它会自动调用 `SnapshotTracker::close`，注销该引用。
*   **防止 GC**: 只要 `SnapshotNonce` 存在，系统就会认为该 `SeqNo` 对应的数据仍然被“观察”着，因此任何在此 `SeqNo` 之后被覆盖或删除的旧版本数据，都不会被物理清理。
*   **用途**: 它被 `Snapshot` 结构体和 `Iter` 迭代器持有，确保在读取或遍历过程中，底层数据版本不会凭空消失。

### 2. SnapshotTracker
`SnapshotTracker` 是全局单例组件，负责管理所有活跃的快照，并计算“安全 GC 水位线”（Watermark）。

*   **引用计数**: 它内部维护一个映射表（`DashMap<SeqNo, usize>`），记录每个活跃 `SeqNo` 有多少个 `SnapshotNonce` 指向它。
*   **GC 水位线 (Watermark)**:
    *   `snapshot_tracker.gc()` 方法会遍历所有活跃的快照，找到**最小**的那个 `SeqNo`。
    *   这个最小值减 1，即为 `lowest_freed_instant`。
    *   任何 `SeqNo` 小于等于这个水位线的旧版本数据，都被认为是安全的，可以被 Compaction 过程物理删除（GC）。
*   **发布更新**: 当新的批次提交时，调用 `publish` 更新全局最新的 Sequence Number。
*   **推进策略 (pullup)**: 在没有活跃快照的情况下，水印可能会停留在较旧的位置。`pullup` 方法会在 Memtable 旋转等维护时机被调用（如 `src/keyspace/mod.rs`），它会在 `data` 为空时强制将水印提升到当前最新序列号附近，确保 GC 能够正常进行。

### 4. 技术选型：为什么使用 DashMap？
在 `SnapshotTracker` 中使用 `DashMap` 而非 `RwLock<HashMap>` 是出于以下考虑：

1.  **极高的并发写性能**: `SnapshotTracker::open` 和 `SnapshotTracker::close` 会在每次快照开启和迭代器创建时被频繁调用。`DashMap` 通过分片锁（Sharding）大幅减少了多线程同时更新不同 `SeqNo` 引用计数时的锁竞争。
2.  **减少写放大导致的锁瓶颈**: 在高并发读取场景下，每一个读取任务都需要获取一个“快照”，如果使用全局 `RwLock`，所有的读取者都会在写入计数器时被序列化，从而成为系统的性能瓶颈。
3.  **便利的原子修改 API**: `DashMap` 提供的 `entry` 和 `alter` 接口使得“如果不存在则插入 1，否则加 1”的操作变得非常简洁且线程安全。

### 5. 事务隔离与 Compaction 的交互
在 Fjall 中，快照隔离（Snapshot Isolation）并非一个可选的“附加项”，而是系统 MVCC 架构的**核心组成部分**。

#### 实现代码位置
*   **基础快照**: `src/snapshot.rs`, `src/snapshot_nonce.rs`
*   **冲突管理**: `src/tx/optimistic/conflict_manager.rs`
*   **提交仲裁 (Oracle)**: `src/tx/optimistic/oracle.rs`
*   **事务逻辑**: `src/tx/write_tx.rs` (基础 RYOW), `src/tx/optimistic/write_tx.rs` (乐观并发控制)

#### 强制性与可选性
*   **强制一致性**: 大部分的读取接口（如 `iter`, `range`, `prefix`）在内部都会**强制**申请一个快照来保证遍历过程中的视图一致性。
*   **事务使用**: 通过 `OptimisticTxDatabase` 显式开启的事务会自动提供快照隔离或更高级的串行化快照隔离（SSI）。
*   **单点读**: `keyspace.get()` 虽然看起来是直接读，但底层也是基于当前的 Sequence Number 进行过滤，本质上是针对“最新时刻”的瞬时快照。

#### 快照对 Compaction 的影响
这是一个常见的误区：**快照并不会停止 Compaction 线程**。

1.  **后台持续运行**: Compaction 线程（`src/compaction/worker.rs`）会一直在后台运行，寻找可以合并的文件。
2.  **受限的垃圾回收 (GC)**: Compaction 在进行数据归并并决定是否删除一个旧版本（或墓碑标记）时，会参考 `SnapshotTracker` 提供的 `safe_to_gc` 水位线。
3.  **版本保留**:
    *   如果一个 Key 有多个版本，且某个版本的 `SeqNo > safe_to_gc`，则 Compaction **必须保留**该版本，即使它已经被更新的版本覆盖了。
    *   如果数据版本 `SeqNo <= safe_to_gc`，Compaction 才会真正将其物理删除。
4.  **副作用**: 如果用户持有一个快照长时间不释放，会导致 `safe_to_gc` 水位线被“钉住”在旧位置。此时 Compaction 依然在跑，文件依然在合并，但**空间的实际回收会停滞**，导致磁盘空间占用上涨（写放大增加）。这就是为什么开发建议中强调“快照应尽量短命”的原因。

### 6. Memtable 内部实现与版本管理

#### 实现代码位置
`Memtable` 的核心实现不在 `fjall` 仓库中，而是在其底层的 `lsm-tree` crate 中（`lsm-tree/src/memtable/mod.rs`）。`fjall` 通过 `Arc<Memtable>` 来引用和管理这些内存表。

#### 数据结构与版本存储
*   **有序结构**: `lsm-tree` 的 Memtable 通常基于 **SkipList**（跳表）实现，这保证了高效的插入和按序遍历。
*   **版本链实现**:
    *   **非显式链**: `fjall` 没有为每个 Key 维护一个显式的指针链表（Linked List）来连接不同版本。
    *   **独立条目**: 相反，它将 `(UserKey, SeqNo, ValueType)` 作为一个整体的 **InternalKey**。对于同一个 UserKey，不同的 SeqNo 代表不同的版本，每个版本在跳表中都是一个**独立的节点**。
    *   **物理存储**: `lsm-tree` 使用 `crossbeam_skiplist::SkipMap<InternalKey, UserValue>` 来存储这些数据。
    *   **排序机制**: `InternalKey` 实现了 `Ord` trait，排序规则为：先按 `UserKey` 升序，若 UserKey 相同，则按 `SeqNo` **降序**。
        ```rust
        // lsm-tree/src/key.rs
        impl Ord for InternalKey {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                (&self.user_key, Reverse(self.seqno)).cmp(&(&other.user_key, Reverse(other.seqno)))
            }
        }
        ```
        这意味着当你调用 `memtable.get(key)` 时，跳表会找到该 Key 对应的第一个条目，而由于降序排列，这个条目必然是**序列号最大（最新）** 的那个版本。这就构成了隐式的“版本链”。

#### 值的存储 (UserValue)
您观察到的 `UserValue` 确实就是字节数组，但在实现上做了一层封装：
*   **类型定义**: `pub type UserValue = Slice;`
*   **Slice 实现**: `Slice` 是 `lsm-tree` crate 定义的一个结构体，本质上是 **引用计数的不可变字节数组**。
    *   默认情况下基于 `byteview::ByteView` 实现。
    *   如果开启 `bytes` feature，则基于 `bytes::Bytes` 实现。
*   **设计意图**: 使用 `Slice` 而非单纯的 `Vec<u8>` 或 `Box<[u8]>` 是为了实现**零拷贝 (Zero-Copy)** 或低成本拷贝。当数据从 Memtable 刷写到磁盘，或者在内部传递时，只需增加引用计数，而不必复制底层的内存数据，从而极大地提升了内存操作的性能。

#### 内存表内的 GC 机制
**Memtable 内部没有即时的垃圾回收（GC）机制。**
*   **Append-Only**: Memtable 是一个 Append-Only 的结构。当你更新一个 Key 或删除一个 Key 时，系统只是简单地向跳表中插入一个新的条目（新的 `SeqNo`）。旧的条目依然存在于内存中，占用内存空间。
*   **清理时机**:
    1.  **Flush 阶段**: 这是一个关键的优化点。当 Memtable 满并被刷写到磁盘（L0 SSTable）时，`FlushWorker` 会获取当前的 `safe_to_gc` 水位线。刷写过程中，任何早于该水位线的旧版本数据都会被**丢弃**，不会写入磁盘。因此，**Flush 过程本身就是一次 GC**。
    2.  **Compaction 阶段**: 如果旧版本数据在 Flush 时因为快照保护而被保留到了磁盘上，它们将在后续的 Compaction 过程中被清理。


### 7. Memtable
Memtable 的底层并不使用 Rust 标准库的 `BTreeMap`，而是使用了 `crossbeam-skiplist` 实现的无锁跳表 (`SkipMap`)。

- **并发控制**: 支持无锁（Lock-free）的并发读取。
- **有序性**: 保证数据按 Key 有序排列，支持高效的范围查询。

```rust
// lsm-tree/src/memtable/mod.rs
pub struct Memtable {
    pub items: SkipMap<InternalKey, UserValue>,
    // ...
}
```
Fjall 不维护显式的版本链表。相反，它利用组合键的排序特性来实现隐式版本管理。

*   **Key 结构**: `InternalKey` = `(UserKey, SeqNo, ValueType)`
*   **排序规则**:
    1.  按 `UserKey` **升序**。
    2.  若 UserKey 相同，按 `SeqNo` **降序**。

```rust
impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (&self.user_key, Reverse(self.seqno)).cmp(&(&other.user_key, Reverse(other.seqno)))
    }
}
```

**版本链效果**:
当你查询某个 `UserKey` 时，跳表会定位到该 Key 的第一个条目。由于 `SeqNo` 是降序排列的，第一个条目必然是**最新**的版本。随后的条目依次是旧版本。这在逻辑上形成了一个版本链，且对缓存友好。

值的类型定义为 `Slice`，而非简单的 `Vec<u8>`。
*   **Slice**: 这是一个引用计数的不可变字节数组（基于 `Arc`/`ByteView`）。
*   **零拷贝**: 当数据在 Memtable、Block Cache 和磁盘 I/O 之间流转时，系统只传递 `Slice` 的引用，避免了大块数据的内存复制。

### 8. compaction
*   **Append-Only**: Memtable 在内存中是纯追加模式。
*   **无即时清理**: 更新和删除操作只是写入新的条目（包括墓碑标记）。旧版本数据会一直驻留在内存中占用空间，直到 Memtable 满。

当 Memtable 刷写到 L0 SSTable 时，会执行第一次强有力的 GC：
1.  **获取水位线**: 系统查询 `SnapshotTracker` 获取当前的 `safe_to_gc` 序列号。
2.  **过滤**: 在写入磁盘前，任何 `SeqNo < safe_to_gc` 的旧版本数据（如果已被新版本覆盖）或墓碑，都会被直接丢弃。
3.  **效果**: 只有活跃快照所需的版本才会落盘。这显著减少了写放大。

如果在 Flush 时某些旧版本因为被快照保护而保留了下来，它们最终会在后台的 Compaction 过程中被清理。机制与 Flush 类似，也是基于当时的 `safe_to_gc` 水位线。

删除操作本质上是一次特殊的写入：
*   插入一个 `InternalKey`，其 `ValueType` 为 `Tombstone`。
*   在读取时，如果最新版本是墓碑，则返回 `None`（表示 Key 不存在）。
*   墓碑本身也是有版本的，受 GC 水位线控制。

## 多源数据合并与区间堆 (Merger & IntervalHeap)

LSM-tree 的核心挑战之一是如何高效地合并来自多个不同来源（Memtable、L0 SSTable、或不同层级的 Run）的有序列流。Fjall 通过 `lsm-tree` crate 中的 `Merger` 结构实现了这一功能。

### 1. 技术选型：为什么选择 IntervalHeap？
`Merger` 内部使用了外部 crate [`interval-heap`](https://crates.io/crates/interval-heap)。 
- **传统二叉堆 (BinaryHeap)**: 通常只支持从一端（最大或最小）高效提取数据。
- **区间堆 (IntervalHeap)**: 可以在 $O(1)$ 时间内同时获取**极大值**和**极小值**，并能以 $O(\log n)$ 的复杂度弹出它们。

### 2. 核心价值：双端迭代 (Double-Ended Iterator)
这是 Fjall 支持高性能双向扫描的关键。
- **正向扫描 (`next`)**: `Merger` 从区间堆中弹出当前所有子流中最小的条目。
- **反向扫描 (`next_back`)**: `Merger` 从区间堆中弹出当前所有子流中最大的条目。
由于 `IntervalHeap` 能同时管理两端极值，合并后的迭代器可以无缝地支持 `DoubleEndedIterator` 接口，而不会因为切换扫描方向而导致性能大幅下降。

### 3. 应用场景
`Merger` 构成了 `lsm-tree` 几乎所有数据流动的基础：
- **范围查询 (`TreeIter`)**: 合并活跃 Memtable、所有密封 Memtable 及所有磁盘 SSTable 的数据流。
- **刷写 (Flush)**: 合并多个密封的 Memtable 写入 L0。
- **压缩 (Compaction)**: 合并选中的多个 SSTable 并根据 GC 水位线过滤，生成新的 SSTable。

通过这种设计，Fjall 确保了无论数据源多么分散，最终呈现给用户的都是一个高度一致且支持双向操作的有序视图。
