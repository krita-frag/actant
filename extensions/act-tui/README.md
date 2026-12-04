# act-ext-tui

Actant 的终端控制台：vim 风格的 [`act-service`](../act-service) 协议 v1 客户端，
基于 [Textual](https://github.com/Textualize/textual)。纯 HTTP 客户端，不依赖
`actant` 本体的进程内 API——任何暴露服务协议 v1 的端点都可以连。

## 功能

- 工作流列表：状态/进度/时长/错误列，`/` 过滤、`s` 排序、`a` 归档切换、统计头；
- 详情：Journal（SSE 实时滚动）/ Tasks / Result / Raw / **Timeline** 五个 tab；
- journal 搜索（`/`）：子串过滤 journal 行，escape 恢复全量；
- 等待点发现器（`w`）：从 journal 提取活跃等待点 key；
- 信号递交（`s`）：面板选 key + payload 直接唤醒等待点（payload 支持明文或 `base64:` 前缀）；
- 集群节点屏（列表 `N`）：本节点快照 + 在线 peer，展示 role/state/容量/在途任务/心跳/标签/平台/配额；`⏎`/`n` 查看节点详情（本节点含在途任务表），`d` 排空/恢复本节点（确认模态）；
- watch（列表 `w`）：工作流到终态时通知 + 铃声，不用盯屏；
- journal 导出（详情 `e`）：一键落盘 JSON 供排障/贴报告；
- Ctrl+P 命令面板：模糊搜索当前屏全部动作（含系统命令）；
- 远端提交（`o`）：选宿主已登记定义 + JSON 参数；
- 重跑（`R`）：按原 invocation 克隆选中工作流，定义按宿主登记自动解析；
- 错误速查（`x`）：跳到首个 Failed 行并显示错误摘要；
- 取消（`d`，确认模态）；jumplist（`Ctrl-o` / `Ctrl-i`）；
- vim 移动：`j/k`、`g`/`G`（置顶/置底）、`Ctrl-d`/`Ctrl-u`（翻页）、`⏎` 进入、`q` 返回、`?` 帮助。

## 安装

在本仓库内开发（推荐）：

```bash
uv pip install -e "extensions/act-service"
uv pip install -e "extensions/act-tui"
```

只跑测试、不做安装时，用 `PYTHONPATH`：

```bash
PYTHONPATH="extensions/act-service:extensions/act-tui" \
  uv run pytest extensions/act-tui/tests
```

## 快速开始

```bash
# 服务端（任意暴露协议 v1 的进程；本仓库可用 act-service 快速起一个）
act-tui --url http://127.0.0.1:PORT

# 或
python -m act_ext_tui --url http://127.0.0.1:PORT --refresh-s 2.0 --archived
```

## 键位

| 键 | 列表 | 详情 |
| --- | --- | --- |
| `j/k`、`g/G`、`Ctrl-d/u` | 移动 | 滚动 |
| `⏎` | 进入详情 | — |
| `q` / `escape` | 退出 | 返回列表 |
| `/` | 过滤（`⏎` 应用，`escape` 清除） | — |
| `s` | 循环排序键（severity/flow/id/duration/updated） | 递交等待点信号（选 key + payload，支持明文或 `base64:` 前缀） |
| `a` | 切换 include_archived | — |
| `r` | 立即刷新 | 重拉 journal/state |
| `d` | 取消（确认模态） | 取消 |
| `N` | 集群节点屏 | — |
| `o` | 提交工作流（选定义 + JSON 参数） | — |
| `R` | 按原 invocation 重跑选中工作流 | — |
| `x` | 跳到首个 Failed 行并显示错误 | — |
| `w` | watch/取消 watch（终态通知+铃声） | 等待点面板 |
| `e` | — | 导出 journal 到当前目录（JSON） |
| `1-5` | — | 切换 tab（Journal/Tasks/Result/Raw/Timeline） |
| `/` | 过滤列表 | 搜索 journal（escape 恢复） |
| `Ctrl-o` / `Ctrl-i` | jumplist 后退/前进 | 同 |
| `?` | 帮助 | 帮助 |

### 集群节点屏

| 键 | 动作 |
| --- | --- |
| `j/k`、`g/G`、`Ctrl-d/u` | 移动 / 置顶底 / 翻页 |
| `⏎` / `n` | 节点详情（身份、状态、容量、标签、监听地址、本节点在途任务） |
| `d` | 排空/恢复本节点（确认模态；远端 peer 无控制面） |
| `r` | 立即刷新集群视图 |
| `q` / `escape` | 返回工作流列表 |

## 信任模型

协议支持 **HMAC 请求签名鉴权**（act-service 0.2.1 起提供；本工具依赖
>= 0.3.0）：部署时
`python -m act_ext_service.genkey` 生成密钥，服务端 `ServiceServer(auth_key=...)`
与客户端各持一份；本工具经 `--auth-key` 或环境变量 `ACT_SERVICE_AUTH_KEY`
传入后每个请求自动签名（时间窗 + nonce 防重放），状态栏显示 `●signed`。

- 密钥是部署工件（与引擎 `payload_signing_key` 同哲学），无账号、无中心；
- 签名防伪造/篡改/重放，**不加密数据**：journal 明文在网段内仍可被嗅探读取，
  防读需 TLS 或 iroh（第 3 层）；
- 服务端会 `cloudpickle.loads` 客户端提交的载荷——签名后该攻击面收敛为
  持密钥者；`$pickle` 结果载荷同样会被 `ServiceClient` 自动反序列化；
- 未设密钥连接远程地址时仍视为可信网络假设，连接前请自行评估。


## Limitations（协议 v1 现状）

- 列表状态经 `GET /v1/workflows?expand=summary` 单请求获取（上游
  act-service >= 0.3.0）；起始时间取 summary 的 `started_at_ms`（尚未
  Running 时退回 journal 首事件），flow 名与终态终点取自 journal 尾窗
  （每 id 一次有界读并在会话内缓存）；
- 列表轮询的摘要不含任务结果（`get_workflow_state_summary` 口径），
  Tasks tab 的逐任务数据在详情打开时经全量快照按需刷新；
- journal 的 raw 审计出口（`?raw=1`）上游已就绪，Raw tab 展示 raw 历史
  （act-service < 0.3.0 无该端点时降级为不可用提示）；
- JSON 参数提交受限于 JSON 类型（字符串/数值/列表/对象）；复杂数据类型
  走本地代码 `start_flow` 路径；
- 集群节点屏读的是本节点 `health` 快照、在途任务表与 `peers()` 在线视图；
  节点写操作仅支持本节点排空/恢复（`update_node_state`），远端 peer 只能
  观测容量/slot 占用，没有任务级读面；本节点 labels/quotas/platform 无运行时
  读面，以 `—` 展示，peer 的值来自心跳。
