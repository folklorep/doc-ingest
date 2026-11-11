# -*- coding: utf-8 -*-
"""进程内事件总线：worker 推，SSE 订阅。

为什么不用"SSE 那边定时查数据库"？
    查得慢会漏事件：切分阶段只要 10ms，200ms 轮询一次就永远看不到它。
    实测过这个坑 —— 前端进度条直接从 parsing 跳到 indexing，
    面试官问"你怎么保证不丢阶段"，答"调小轮询间隔"是没底的。

    正确做法是让**产生状态变化的人主动广播**：
    worker 写完库 → publish 一条 → 所有订阅者立刻收到。
    SSE 的职责只剩"把事件转成 text/event-stream"，没有轮询。

代价：
    事件总线只在单进程内有效。多进程部署时这里要换成 Redis pub/sub
    或消息队列 —— 这也是为什么 README 里写着"目前只支持单进程"。
"""
import queue
import threading


class EventBus:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subs = {}                     # job_id -> {Queue, ...}

    def subscribe(self, job_id: str) -> "queue.Queue":
        q = queue.Queue(maxsize=256)
        with self._lock:
            self._subs.setdefault(job_id, set()).add(q)
        return q

    def unsubscribe(self, job_id: str, q: "queue.Queue") -> None:
        with self._lock:
            subs = self._subs.get(job_id)
            if subs is not None:
                subs.discard(q)
                if not subs:
                    self._subs.pop(job_id, None)

    def publish(self, job_id: str, payload: dict) -> None:
        with self._lock:
            subs = list(self._subs.get(job_id, ()))
        for q in subs:
            try:
                q.put_nowait(payload)
            except queue.Full:
                # 订阅者太慢就丢事件：进度是可丢的，任务状态在库里，不会错
                pass

    def subscriber_count(self, job_id: str) -> int:
        with self._lock:
            return len(self._subs.get(job_id, ()))
