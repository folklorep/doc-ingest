# -*- coding: utf-8 -*-
"""索引层：内存里的检索索引 + 重建策略。

一个必须能回答的问题：**为什么不把索引持久化到磁盘？**

    因为这里的索引是"词袋 + TF-IDF"，它依赖全量语料的 DF 统计。
    持久化下来意味着：新增一份文档 → 所有词权重都变 → 还是得全量重算。
    那不如老实承认"索引是缓存，库里的 chunk 才是真相"，启动时重建一遍。

    代价是冷启动有个固定开销，所以我把这个开销**测出来**写在 README 里
    （800 块大约多少毫秒），而不是假装它不存在。

线程安全：
    重建时先构建**新的** store，构建完再整体替换引用（swap）。
    检索线程拿到的要么是旧索引、要么是新索引，不会看到"建到一半"的索引。
    加锁只保护"读引用"这一瞬间，检索本身在锁外跑。
"""
import threading
import time
from typing import Any, Dict, List

import core


class IndexManager:
    def __init__(self, db):
        self.db = db
        self._lock = threading.RLock()
        self._store = None
        self._chunks: List[Dict[str, Any]] = []
        self.last_rebuild_ms: float = 0.0
        self.rebuild_count: int = 0

    # ---------------------------------------------------------------- 重建
    def rebuild(self) -> float:
        """从库里所有 chunk 重建成索引。返回耗时（毫秒）。"""
        t0 = time.perf_counter()
        rows = self.db.all_chunks()
        chunks = [
            {
                "text": r["text"],
                "tag": r["heading"] or "",
                "source": r["name"],
                "heading": r["heading"] or "",
                "page": r["page"],
                "doc_id": r["doc_id"],
                "idx": r["idx"],
            }
            for r in rows
        ]
        store = core.build_store(chunks)          # 在锁外构建
        ms = (time.perf_counter() - t0) * 1000

        with self._lock:                          # 只锁"替换"这一下
            self._store = store
            self._chunks = chunks
            self.last_rebuild_ms = round(ms, 1)
            self.rebuild_count += 1
        return ms

    # ---------------------------------------------------------------- 检索
    def search(self, query: str, top_k: int = 3) -> List[Dict[str, Any]]:
        with self._lock:
            store = self._store
        if store is None:
            return []
        hits = store.search(query, top_k)
        return [
            {
                "text": h.get("text", "")[:300],
                "heading": h.get("heading", ""),
                "page": h.get("page"),
                "source": h.get("source", ""),
                "doc_id": h.get("doc_id"),
                "chunk_index": h["idx"],
                "score": h.get("score", 0.0),
            }
            for h in hits
        ]

    # ---------------------------------------------------------------- 状态
    def stats(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "chunks_indexed": len(self._chunks),
                "last_rebuild_ms": self.last_rebuild_ms,
                "rebuild_count": self.rebuild_count,
            }
