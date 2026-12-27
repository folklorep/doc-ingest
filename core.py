# -*- coding: utf-8 -*-
"""适配层（adapter）—— 整个服务里**唯一**知道 llm-agent-lite 在哪的模块。

为什么要单独搞一层？

    做法 A：把 chunker.py / vector_store.py 复制一份过来
             → 两份同样的代码，改一处忘一处；面试官问"为什么有两份"，答不上来

    做法 B：在 app.py / worker.py / parser.py 里各写一次 sys.path.append(...)
             → 能用，但"项目一在哪里"这件事散落在四个文件里，耦合很脏

    做法 C（本文件）：只有这里 import 外部项目，其余模块只 `import core`
             → 将来把切分器抽成独立包（pip install llm-agent-core），
               只改这一个文件的 import，其他文件一行不动

这是"依赖倒置"的穷版：把'外部依赖'收缩到一个文件里，而不是散在全局。

⚠️ 复用是有代价的：这份代码和项目一共用同一个切分器和索引实现。
   如果哪天项目一改了 chunk_markdown 的返回结构，这里要跟着改。
   所以下面把"我们依赖了什么"集中列出，便于核对切分、索引与指标校验的依赖。
"""
from pathlib import Path
import sys
import os

# 项目一所在目录（和本目录平级）
CORE_DIR = Path(os.environ.get("AGENT_CORE") or Path(__file__).resolve().parent.parent / "llm-agent-lite").resolve()

if not CORE_DIR.is_dir():
    raise RuntimeError(
        f"找不到 llm-agent-lite：{CORE_DIR}\n"
        "本项目复用它的 chunker / vector_store / grounded，请保持两个目录平级。"
    )

if str(CORE_DIR) not in sys.path:
    sys.path.insert(0, str(CORE_DIR))

from chunker import chunk_markdown          # noqa: E402  （必须在 sys.path 之后）
from grounded import METRIC_TOPIC, MetricClaim  # noqa: E402
from vector_store import VectorStore        # noqa: E402


def build_store(chunks):
    """把块列表变成索引。返回 VectorStore 实例。

    单独包一层的原因：以后换成真 embedding + FAISS 时，改这里就行，
    worker / api 不用知道底层是"词袋向量"还是"神经网络"。
    """
    store = VectorStore()
    store.add(chunks)
    return store


__all__ = ["chunk_markdown", "build_store", "VectorStore", "CORE_DIR", "METRIC_TOPIC", "MetricClaim"]
