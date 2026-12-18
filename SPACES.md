# 同名手册的跨部门隔离实验

两个虚构部门都有 OPS-05.en，均发布第 1 版，回单导出地址不同。用户在提问时不能自行指定部门。网关先验证身份，再选择该工作区独立的数据库、全文索引、上传目录、任务队列和事件总线。检索排名也只使用所在空间的数据。

## 一条命令复现

并排放置本仓库和 [llm-agent-lite](https://github.com/folklorep/llm-agent-lite)，使用 Python 3.12。其他目录布局可用 AGENT_CORE 指向 Agent 根目录。

```bash
python -m pip install -r requirements.txt -r ../llm-agent-lite/requirements-desk.txt
python -m unittest test_spaces
```

[实验](test_spaces.py) 在临时目录创建六个随机凭据，通过两个本机 HTTP 服务上传真实生成的模拟 PDF，每个部门各发布一份手册。六个线程交错发送 24 次工单预览，逐条核对原文归属；再测试跨空间查任务、订阅事件、撤销任务、删除、伪造请求头、旧稿复用和单空间撤回。最后自动清理。它不调用大模型。

| 角色 | 当前发布段落 | 检索、原文与任务 | 发布、删除与版本历史 |
|---|---|---|---|
| viewer | 允许 | 禁止 | 禁止 |
| analyst | 允许 | 允许 | 禁止 |
| publisher | 允许 | 允许 | 允许 |

## 本机接入

设置 INGEST_SPACES 为专用数据目录，INGEST_MEMBERS 为外部 UTF-8 JSON 配置文件的路径。配置是数组，每项有 space、role、sha256 三个字段。space 用小写字母开头，仅允许小写字母、数字、下划线、短横线，最多 32 字符。使用 spaces.generate() 在本机创建随机令牌和对应的十六进制摘要，仅将摘要填入 sha256。不同用户使用不同令牌。不要把配置、令牌和数据目录提交到 Git。

在文档仓库内执行 `python -m uvicorn spaces:configured --factory --host 127.0.0.1 --port 8010 --no-access-log`，在 Agent 内执行 `python -m uvicorn scoped:app --host 127.0.0.1 --port 8765 --no-access-log`。请求使用 Authorization Bearer 头。示例的接口顺序与请求体见 test_spaces.py。预览接口只向固定的本地文档服务转发凭据和主题编号，禁用重定向。无身份返回 401，角色不足返回 403，跨空间资源表现为不存在。Agent 无法取得证据时不返回草稿。

这是单机、单进程的演示方案。成员变更需重启，已有事件流需断开。授权粒度是工作区，每个工作区有自己的后台线程。路径和配置由可信管理员控制。原 app:app 和 desk.py 保留单用户实验用途，没有此隔离能力。不要并行公开旧入口，禁止把此演示部署到公网。
