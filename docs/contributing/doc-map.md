# 文档地图

本页定义“某个事实应该写在哪里”。原则：**同一事实只允许一个权威源，其他位置只链接或生成。**

## 权威源

| 事实 | 唯一权威源 | 展示位置 | 禁止 |
| --- | --- | --- | --- |
| Python 公共 API（`actant/` 层：`@flow`/`@task`/`Runtime` 封装） | 源码 docstring | [Python API](../reference/python-api.md)（索引）· `help()` | 在 Markdown 复写用法说明 |
| PyO3 绑定方法（`actant.actant`） | `actant/actant.pyi` | [PyO3 绑定 API](../reference/pyo3-api.md)（生成） | Rust `///` 复写参数与返回说明 |
| Rust 公共 API（`actant-core` / `actant-common`） | `///` 注释 | rustdoc（见 [Rust API](../reference/rust-api.md)） | 在 Markdown 复写 trait 签名 |
| 配置项与默认值 | `_ActantConfig` / `_NetworkConfig` 签名 | [配置项](../reference/configuration.md)（生成） | 多处维护参数表 |
| CLI 参数 | `actant/cli.py` / `actant/cli_common.py` / `act_ext_service/cli.py` 的 argparse | [CLI](../reference/cli.md)（生成） | 口头描述 |
| 架构决策与边界 | `docs/architecture/*.md` | 本站架构章节 | 源码注释、README、AGENTS 复述 |
| 行为承诺 | 测试断言 | [SLA 基线](../operations/sla-baseline.md) | 只写数字不写来源 |
| 协议版本 | wire 常量 + `CHANGELOG.md` | [框架契约](../architecture/framework-contract.md) | 分散在注释里 |
| 变更历史 | `CHANGELOG.md` | 发布说明 | 每个页面各写一份 |

**被认可的分层例外**：`actant/cli.py` 的 `doctor` 服务探针与
`worker --service-host` 在函数体内惰性导入 `act_ext_service`（`doctor` 缺包时
给出安装提示，worker 在启动阶段报错）。这是唯一被认可的核心包 → 扩展方向依赖，
靠 `test_extension_boundary.py` 的 AST 门禁限制在函数体内；不要在核心包其它
位置仿效。共享 CLI 契约位于 `actant/cli_common.py`，扩展可正常导入它。

## 注释与文档的分工

源码注释只写**离开这行代码就会误解**的内容，其余一律进文档，注释留指针：

| 该写进注释 | 该写进文档 |
| --- | --- |
| 本地不变式：锁纪律、`await` 期间不得持守卫、字段顺序、借用绕行 | 设计动机与取舍（为什么不用另一种方案） |
| 内存 / 带宽上界与其数值来源 | 六条处置腿、时间参数、仲裁规则等流程语义 |
| 调用方契约：参数、返回、异常、幂等性（仅 `///` 或 docstring 覆盖的 API） | 协议帧布局、运维步骤、部署约束 |
| 与文档的小节级指针 | 同一段解释的第二份副本 |

规则：

- 指针格式统一为 `` `docs/<path>.md` 「小节名」 ``，路径以仓库根为基准。
- 指针必须可达：`tests/python/unit/test_docs_contract.py::test_source_doc_references_resolve` 会扫描 `crates/`、`src/`、`actant/` 里指向 `docs/` 页面的引用并断言文件存在、小节名在正文中出现。
- 架构页里的代码符号必须存在：`test_architecture_doc_symbols_exist` 校验 `docs/architecture/*.md` 中反引号标注的标识符在源码里有定义；符号改名时页面必须同步改，否则按失效引用报错（白名单只放非符号的标签词，且条目消失时会要求删除）。
- 注释里出现「为什么会这样设计」「历史上曾经」这类叙述时，先判断它属于哪份文档；属于就搬过去，注释只留一句结论。
- Python docstring 是 Python API 的文档本体，不在 `docs/` 复写；`actant/actant.pyi` 是 PyO3 方法的文档本体，Rust `///` 只留一句话职责。

## 新增内容放哪里

- **入门/教程** → `docs/start/`
- **使用方式、最佳实践** → `docs/guide/`
- **由代码生成的内容** → `docs/reference/`，只放生成指令，不放手写签名
- **分层、协议、持久化、扩展缝** → `docs/architecture/`；执行域边界与性能裁决只写[框架契约](../architecture/framework-contract.md)
- **SLA、混沌、排障** → `docs/operations/`
- **开发流程、测试、风格** → `docs/contributing/`
- **内部计划、一次性分析** → 留在 `plans/` 或 `.trae/`，不进入站点

## 评审检查

1. 这个事实是否已经在别处出现？如果是，改成链接。
2. 改的是 API 吗？如果是，改 docstring / `.pyi`，不要改参考页。
3. 改的是架构决策吗？如果是，只改一个架构页，并检查其他页面是否引用了旧结论。
4. 改的是扩展缝吗？如果是，只改[框架契约](../architecture/framework-contract.md)一处，并在 `tests/rust/unit/runtime/builder.rs` 补一条接线测试；不要在指南页复写缝表格。
5. 链接是否可达？`mkdocs build --strict` 会拦截死链。

## Rust 文档覆盖现状

`missing_docs` 尚未作为 CI 门禁启用：公开项缺口随代码演进变化（以下方统计命令的实时输出为准），一次性补齐会产生无法评审的改动。分阶段计划：

1. 先补 `actant-common`（`common/model.rs`、`common/wire.rs`、`common/config.rs` 占多数），补齐后在 `crates/actant-common/src/lib.rs` 加 `#![warn(missing_docs)]`。
2. 再按模块推进 `actant-core`（`runtime/capability`、`runtime/workflow`、`metrics` 优先），全部清零后启用 crate 级 lint。
3. 最后把 `RUSTFLAGS="-D missing_docs"` 加入 CI 的 clippy 步骤，防止回退。

统计命令：

```bash
RUSTFLAGS="-W missing_docs" cargo check -p actant-common -p actant-core --no-default-features 2>&1 \
  | grep "missing documentation" | wc -l
```
