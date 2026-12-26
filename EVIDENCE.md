# 从 PDF 页码到工单回复核验

[下载项目后打开 replay.html](replay.html) · [13 步快照](replay.json) · [服务端实现](publications.py) · [Agent 接口](https://github.com/folklorep/llm-agent-lite/blob/main/EVIDENCE.md) · [联调检查](https://github.com/folklorep/doc-ingest/actions/workflows/evidence.yml)

案例使用两份虚构的回单操作手册。V1 引用第 2 页的 History，V2 切到第 3 页的 Documents。重新启用第一份手册时生成 V3。尽管 V3 和 V1 的正文相同，V1 的旧稿仍须重新核验。

## 复现

将本仓库与 [llm-agent-lite](https://github.com/folklorep/llm-agent-lite/tree/40dd65c3d3e1066967a9a3eba39066e384cb619d) 放在同一父目录。可用环境变量 AGENT_CORE 指定 Agent 根目录。在 doc-ingest 根目录、Python 3.12 虚拟环境中执行以下命令。

```bash
python -m pip install -r requirements.txt -r ../llm-agent-lite/requirements-desk.txt
python tests.py
python -m unittest test_publications
python replay.py
```

脚本在临时目录启动两个 Uvicorn 服务，使用随机回环端口和独立 SQLite 数据库。先生成并上传两份 PDF，等待后台索引完成，再通过 HTTP 依次发布、起草、核验和撤回。测试不使用密钥或生成模型。加 `--write` 刷新 JSON 与 HTML，CI 将生成文件与提交的版本比较。

## 两个容易漏掉的问题

1. **短页串页。** 原切分器会把少于 100 字的块并入前一块，第二页的操作步骤可能显示为第一页。入库时逐个切分带页码的段落，分别测试短页、跳页和两份实际 PDF。旧索引不会自动更新。升级前已入库的文件请用新的数据目录重新解析后再发布。
2. **并发覆盖。** 发布者必须提交上次所见的修订号。服务在一笔 SQLite 写事务中核对修订号、文档状态和选取的原文，再追加一条发布记录。12 个测试线程用同一版号同时发布，1 个成功，11 个得到冲突。回滚是一次新发布，历史记录不改写。

## 对接规则

- `GET /search` 返回 doc_id、chunk_index 和页码等字段。普通搜索仍能检出多个版本，不能把最高分直接当作生效版本。
- `POST /v1/policies/OPS-05.en` 接收 doc_id、chunk_index、quote、expected_revision。初始修订号为 0。运营人员应先核对选段。引文必须在已就绪的文本块内唯一出现。服务保存原文范围与包含文件摘要、页码及块正文的指纹。
- `GET /v1/policies/OPS-05.en` 在一次查询中读取最新发布和来源。查无发布返回 404，来源已撤回返回 410，索引变化返回 409。不会自行恢复老版本。`GET /v1/policies/OPS-05.en/history` 展示最近 100 次变更的元数据。
- Agent 先校验请求操作，再按主题和语言取当前摘录。再次检查会比较修订号、页码、摘要和原文。13 个场景中有 3 次起草、3 次核验通过和 7 次转人工。它们是针对已知故障的断言，不能代表实际客户请求分布。

## 限制

上方 13 步只限本机演示，无登录、审批权限和多租户隔离。发布者负责内容适用性。系统核对解析后的文本，不会逐字节重读原始 PDF 或判断语义真伪。删除文件会使对应引用失效，历史记录仅保存定位信息。核验结果只描述读取时刻，不承诺发送时仍有效。没有自动发送功能。

## 月度指标联调

[工作区网关](SPACES.md) 使用独立的 MET 主题发布指标，OPS 手册保持原版。viewer 可读当前发布，不能写入。发布时只校验引文出处，字段含义在 [Agent 接口](https://github.com/folklorep/llm-agent-lite/blob/main/EVIDENCE.md#月度指标核验) 核验。以下实验单独运行，不改变上方的 13 步快照。

```bash
python -m unittest -v test_spaces.MetricIntegration
```

[测试代码](test_spaces.py) 在本机启动两个 HTTP 服务，生成临时令牌并实际上传三份模拟 PDF。两个工作区同名主题 MET-05.en 首版的 11 月延迟分别为 125 ms、210 ms。alpha 换到第 3 页的 150 ms 后撤回，beta 的结果应保持不变。

| 情形 | 核验通过 | 转复核 |
| --- | ---: | ---: |
| 无发布、未鉴权 | 0 | 2 |
| 两个首版原值、错误月份、指标、单位、数值、套用另一工作区的数值 | 2 | 5 |
| 换版后提交旧版本、新版旧值、新版新值 | 1 | 2 |
| 撤回后请求两个版本，再核验另一工作区 | 1 | 2 |

单个测试包含 15 次断言式请求，逐次检查状态、原因和引用。4 次返回匹配来源，11 次仅返回复核原因。这是预设案例的预期分布，无法用来估计线上准确率。无需调用模型。
