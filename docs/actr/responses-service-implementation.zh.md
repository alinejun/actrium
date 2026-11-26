# Actr Responses 服务端实现逻辑

链接启动和签名 `.actr` 包共用 `ResponsesWorkload`、`ResponsesService` 和模型适配器。客户端每轮提交历史和新问题，用 RPC 控制请求和上传，通过 DataStream 收回复、传文件字节。服务端在内存中保留正在执行的任务、上传状态、文件和已读取的网页。 [协议定义](../../examples/actr/rust/responses-demo/proto/responses.proto)

## 1. Workload 启动与模型配置

| 启动方式 | Workload 从哪里来 | 模型配置路径 |
|---|---|---|
| `--serve CONFIG` | 启动程序构造 `ResponsesWorkload::linked`，调用 `Node::link` | 命令参数 `CONFIG` |
| `--serve-package BUNDLE` | 启动程序读取包和公钥，以 `StaticTrust` 配置验签，调用 `Node::attach` 加载原生动态库 | `RESPONSES_CONFIG`，省略时取工作目录下的 `actr.toml` |
| `--verify` | 本地用 `Node::link` 启动模拟 Workload | 直接构造 `MockModel` |

链接模式由 Actr 从配置读取信令、Realm 和 Issuer。本地包入口使用回环信令和中继，服务的 Actor 类型从包的 manifest 读取。两条启动路径都先注册 Actor，再调用 `start`。已有 Realm 也可以通过 `actr run --config` 加载包。 [启动入口](../../examples/actr/rust/responses-demo/src/main.rs#L33) · [原生包加载](../../examples/actr/rust/responses-demo/src/main.rs#L178)

真实模型由 `ResponsesWorkload::on_start` 初始化。Workload 用 `serde` 和 `toml` 解析 `[model]`，再用 `std::env::var(&model.api_key_env)` 从宿主进程取 Key。配置或变量有误时，`on_start` 返回错误并中止启动。模型客户端和业务服务构造完成后，把生成的 `ActrWorkload<ActrHandler<ResponsesService>>` 放到 `OnceLock`。外层 `ResponsesDispatcher` 把 RPC 分发和回复类型查询交给生成的 Dispatcher。 [Workload 实现](../../examples/actr/rust/responses-demo/src/lib.rs#L76)

```toml
[model]
base_url = "https://token.huanqiu-ltd.com/v1"
name = "deepseek/deepseek-flash-latest"
api_key_env = "RESPONSES_MODEL_API_KEY"
compact_threshold = 8000
```

`api_key_env` 存变量名，实际 Key 由启动进程的环境传入。生成和压缩共用同一个模型客户端。模型请求用 Bearer 鉴权，网页请求走独立的 HTTP 客户端。 [模型客户端](../../examples/actr/rust/responses-demo/src/upstream.rs#L35)

## 2. 发起问答、收流和取消

1. 客户端生成 `receive_stream_id`，提前注册接收回调，再调用 `CreateResponse`。回调核对发送方是选中的服务端，把早到的分片放进队列。 [客户端发起请求](../../examples/actr/rust/responses-demo/src/client.rs#L54)
2. 服务端用 `ctx.caller_id()` 确定调用方，检查流 ID 是否已占用，解析历史和最后一条用户消息，并校验附件、网页引用的归属。校验失败时由 RPC 返回 `ApiError`。通过后生成 `response_id`，按 `stream_id` 登记调用方和取消令牌。 [请求校验与组装](../../examples/actr/rust/responses-demo/src/service.rs#L270)
3. `CreateResponse` 启动后台任务，RPC 返回 `stream_id` 和 `response_id`。链接模式用 `tokio::spawn`，包内使用动态库运行时管理的 `spawn`。两种模式都用普通 RPC 返回。正文和其他回复事件从后台任务发送。 [RPC 实现](../../examples/actr/rust/responses-demo/src/service.rs#L83) · [任务启动](../../examples/actr/rust/responses-demo/src/service.rs#L541)
4. 模型产生的事件通过容量为 8 的队列交给 `forward_reply`。每个事件编码成一条 `ResponseStreamFrame`，放进同一 `stream_id` 的 `DataChunk.payload`，用 `StreamReliable` 发送，`sequence` 从 1 递增。客户端逐条检查流 ID 和序号，再把增量组装成完整的输出。联调客户端的 RPC 超时是 20 秒，单次等下一条回复事件最多 60 秒。 [服务端发流](../../examples/actr/rust/responses-demo/src/service.rs#L555) · [客户端收流](../../examples/actr/rust/responses-demo/src/client.rs#L278)

生成失败时，服务端发送 `response_failed` 并带上 `model_error`。发送最终事件后，任务从回复表移除，客户端注销接收流。如果数据流中断或等待超时，客户端尝试取消并注销接收流。 [错误与清理](../../examples/actr/rust/responses-demo/src/service.rs#L115) · [客户端收尾](../../examples/actr/rust/responses-demo/src/client.rs#L127)

`CancelStream` 按流 ID 查找任务并校验归属。取消生成时，后台任务停止当前的模型 HTTP 读取和回复转发，远端推理何时停止由模型服务决定。取消上传时，上传进入失败状态并注销接收流。Workload 停止时会取消剩余的回复和上传。 [取消 RPC](../../examples/actr/rust/responses-demo/src/service.rs#L154) · [Workload 停止](../../examples/actr/rust/responses-demo/src/lib.rs#L134)

## 3. 附件上传和引用

1. `BeginUpload` 校验文件名、类型、用途和声明大小，单文件上限为 16 MiB。服务端分配上传 `stream_id`，注册接收回调，返回 16 KiB 的分片大小。 [上传入口](../../examples/actr/rust/responses-demo/src/service.rs#L181)
2. 客户端按序用 DataStream 发送原始字节。服务端校验发送方、从 1 开始的分片序号和实际字节数，最后一片长度应等于剩余字节数。顺序或长度错误会把上传标成失败。 [收分片](../../examples/actr/rust/responses-demo/src/service.rs#L471)
3. `FinishUpload` 到得比最后一个分片早时，立即返回 `upload_pending`，释放 RPC 处理位置。模拟客户端间隔 30 毫秒重试，总等待上限为 8 秒。收齐后文件存入内存，生成 `file_id`。重复完成同一上传会拿到同一个 ID。 [完成上传](../../examples/actr/rust/responses-demo/src/service.rs#L227) · [客户端重试](../../examples/actr/rust/responses-demo/src/client.rs#L176)

问答时，`InputFile` 或 `InputImage` 只带 `file_id`。服务端按文件归属取回内容。UTF-8 的 `text/*` 文件直接放入模型输入，每份最多取 36,000 字符。图片转成带 Base64 数据的 `input_image`，其他文件转成 `input_file`。当前配置的模型实测拒绝原图输入，已验证的能力包括图片上传和文本附件引用。 [附件映射](../../examples/actr/rust/responses-demo/src/upstream.rs#L388)

## 4. 多轮上下文和压缩

客户端把本轮 `output` 追加到历史，再和下一条问题一起发送。开启 `context_management` 后，服务端按 `input` 的 Protobuf 编码字节数加上 `instructions` 的字节数，除以 4 向上取整来估算 Token。阈值优先取本轮 `compact_threshold`，其次取服务配置，真实模型默认 8,000，模拟模型默认 256。这个估算发生在展开附件和网页正文之前。 [触发条件](../../examples/actr/rust/responses-demo/src/service.rs#L437)

达到阈值且至少已有三条用户消息时，保留当前问题和上一轮原始项目。用更早的项目生成摘要。真实模型先单独处理一条摘要请求，输入是较早消息的文字和可能已有的摘要。摘要完成后，服务端发出一个 `CompactionItem`，通过 `output_item_done` 返回，用同一项替换本轮模型输入的旧历史前缀，再生成这一轮的回答。 [真实模型摘要](../../examples/actr/rust/responses-demo/src/upstream.rs#L114) · [压缩结果发流](../../examples/actr/rust/responses-demo/src/model.rs#L257)

例子里的问答各占一个 `Item`。`replaced_input_count` 数的是项目，搜索结果等也各占一个项目。

```text
本轮 input     问1、答1、问2、答2、问3
服务端返回     CompactionItem { replaced_input_count: 2 }、答3
下一轮 input   压缩项、问2、答2、问3、答3、问4
```

正常结束后，客户端用最新的已完成压缩项替换指定前缀，再追加其余输出。命令行客户端在内存中维护下一轮 `input`，已打印的回复保留在终端。摘要只包含文字，后续若要用原附件或网页正文，需要带回对应的 `file_id` 或 `page_id`。服务进程退出时，内存中的文件和网页引用失效。 [客户端更新上下文](../../examples/actr/rust/responses-demo/src/client.rs#L483)

## 5. 联网搜索、读网页和引用

- **搜索。** 请求带 `TOOL_WEB_SEARCH` 时，生成回答的 HTTP 请求加入 `deepseek_web_search`，并同时设置工具对象的 `type` 和 `name`。第三方入口处理联网请求，Actr 转发上游流中的正文、思考摘要和结束状态。普通问答和压缩摘要请求省略 `tools`。 [模型请求](../../examples/actr/rust/responses-demo/src/upstream.rs#L75)
- **网页读取。** 请求带 `TOOL_READ_WEB_PAGE` 时，服务端从最后一条用户消息里取第一个可识别的 HTTP 或 HTTPS 链接。网络请求按公开地址规则筛选 DNS 结果和跳转目标。抓取最多 1 MiB，从 HTML 或纯文本中取最多 12,000 字符。成功后以 `OpenPageAction` 返回标题、链接和 `page_id`。下一轮带回这个项目时，服务端复用缓存的正文。 [链接识别](../../examples/actr/rust/responses-demo/src/service.rs#L596) · [网页读取](../../examples/actr/rust/responses-demo/src/web.rs#L46)
- **引用。** 发模型前，把 Actr 读取的网页正文编号成 `[1]`、`[2]` 等资料。模型回答出现相应编号时，适配器按字符位置生成 `UrlCitation`，通过 `output_text_annotation_added` 发回。第三方搜索的实测响应提供正文，没有返回可直接映射的搜索调用和来源列表。 [输入组装](../../examples/actr/rust/responses-demo/src/upstream.rs#L326) · [引用生成](../../examples/actr/rust/responses-demo/src/upstream.rs#L497)

## 6. 模型请求和事件转换

服务端依赖 `ResponseModel::generate`。真实实现是 `UpstreamModel`，把本轮输入映射为 Responses API 的 `input`，发 `POST {base_url}/responses`，带 `stream: true`。思考关闭时传 `none`，开启时用 `low` 并转发思考摘要。续写时带回未完成的助手文字，再追加一条继续回答的指令。上游 HTTP 连接超时为 10 秒，整个请求最多等 120 秒。 [模型接口](../../examples/actr/rust/responses-demo/src/model.rs#L57) · [HTTP 请求](../../examples/actr/rust/responses-demo/src/upstream.rs#L75)

模型适配器在联网和生成前先发 `response_created`。它按 SSE 事件边界读取 HTTP 响应，增量到达时创建或更新当前输出项，然后封装成 Actr 侧事件。

| 上游 SSE | Actr 侧事件 |
|---|---|
| `response.output_text.delta` | `output_text_delta` |
| `response.reasoning_summary_text.delta` | 启用思考时发 `reasoning_summary_text_delta` |
| `response.refusal.delta` | `refusal_delta` |
| `response.completed` 或 `response.incomplete` | 完结当前内容和输出项，再发 `response_completed` 或 `response_incomplete`，包含已组装的输出和可用的 Token 用量 |
| `response.failed`、`error` 或上游未正常结束 | 生成任务返回错误，服务端发 `response_failed` |

启用 `generate_title` 时，当前实现用问题的前 32 个字符作为标题。 [流式事件转换](../../examples/actr/rust/responses-demo/src/upstream.rs#L208) · [SSE 读取](../../examples/actr/rust/responses-demo/src/upstream.rs#L579)

## 7. 签名包、启动和验证

`pack-service.sh` 分别构建宿主二进制和原生动态库。动态库由 `entry!` 导出 Workload，`actr build` 把动态库和协议打进归档并用发布者私钥签名，`actr pkg verify` 用公钥验签。交付目录 `dist/service` 包含 `responses-service.actr`、公钥、`actr.toml` 和宿主二进制。当前包编译目标为 macOS arm64。模型 Key 从运行环境读取，签名私钥由构建机持有。 [打包脚本](../../examples/actr/rust/responses-demo/pack-service.sh)

本地直接启动时，进入 `examples/actr/rust/responses-demo/dist/service`，设置 `RESPONSES_MODEL_API_KEY` 后运行下面这条命令。

```text
RESPONSES_CONFIG=./actr.toml ./actr-responses-demo --serve-package .
```

已有 Realm 时，把信令、Issuer、Realm 和验签公钥路径填进 `actr.toml`，从同一目录运行 `RESPONSES_CONFIG=./actr.toml actr run --config ./actr.toml`。

- `--verify` 使用模拟模型跑协议回归，包含多分片上传、思考摘要、引用、取消和错误事件。
- `--verify-live CONFIG` 用链接 Workload 对接真实模型。同一条请求分别开启和关闭联网，用公开的 drand 轮次数据核对答案。用例也覆盖流式问答、文本附件、读网页、多轮引用和压缩。
- `--verify-package .` 用同一套真实用例加载并验证签名包。当前签名包已通过上述流程及取消测试，也单独验证了直接启动、缺少 Key 的启动失败和正常退出。 [真实模型用例](../../examples/actr/rust/responses-demo/src/verify.rs#L20)
