# 市集通讯台

分时经营的市集里，值守和普通摊位通过同一个有限容量的中继递交工作通知。工具用本地合成资料模拟中继与独立收件台，能够核对身份、窗口、用途和路线签名，并查询实际占用与下游确认。不访问真实市场网络。事件时间为从演练起点算起的整数毫秒。

## 运行

需要 Node.js 22.23.4，使用内置 Ed25519、SQLite、测试运行器。无第三方依赖。

```sh
npm test
npm run build
npm run acceptance
node cli.js --help
node tools/workload.js '{"count":12,"chunkSize":29,"returnEvery":2}'
```

验收从 CLI 分两截接收签名通知，调度一轮，模拟收据迟到、恢复原回执和过期处理。工作负载入口使用合成通知、分块和迟收回执，输出实际原件核对与各项计量，elapsedMs 是本次本地执行的耗时。

## 身份及窗口

每个发端、中继和收件台分别运行 keygen，公钥文件含 publicKey，私钥文件仅供相应端使用。配置 JSON 含以下字段。

| 字段 | 含义 |
| --- | --- |
| market | 演练市场标识 |
| relayKey, sinkKey | 两个独立身份的 Ed25519 公钥 |
| capacity | 一轮可投递的通知帧字节上限 |
| dutyReserve | 普通消息不得动用的值守保留字节 |
| bufferBytes | 各输入流累计保留的半帧字节上限 |
| queueBytes | 尚未确收的活跃事项累计帧字节上限 |
| peers | 各发端的 id、key、lane、areas、weight |
| shifts | 各场次 id、opens、closes |

通过 trust 计算并经独立渠道固定配置摘要。gateway-bind 与 sink-bind 分别初始化自己的数据文件。lane 为 duty 或 trader，分区 areas 通过配置确定。值守用途为 aisle-check、cleanup-report、arrival，普通用途为 stall-ready、stall-packed、stock-note。每个发端有自己的权限。场次互不重叠，通知的失效时间不能越过其场次的结束。

## 通知和输入

sign 接收 `{peer,request,shift,lane,area,action,issued,expires,note}`，生成签名信封。note 是 0–1536 个合成英文字符、数字、点、连字符及空格。业务请求以发端标识和请求号共同唯一。通信签名域为 market-uplink/v1/instruction 后接换行与 UTF-8 规范 JSON，规范 JSON 的对象键排序。

encode 将 JSON 信封编码为二进制帧。前四字节是 MKT1，后四字节是无符号大端正文长度，正文为规范 UTF-8 JSON，长度上限 4096。feed 接收最多 65536 字节的本地文件块，每次指定输入流、预绑定发端及事件时刻，末块传 final=true。合法帧经独立认证再进入队列；未知头、非法长度、编码错误、结束时截断各有明确失败分类。分块过程每流持久缓存，合计受 bufferBytes 限制，最多 32 个打开流。溢出时丢掉本次剩余半帧并报告。discard-stream 可释放指定流的缓存，保留已经入账的消息。

submit 直接提交单个签名通知，与 feed 使用同一接纳规则。重投相同原件返回原来的编号和现行状态，不重复占队列。请求号相同但正文变动被拒绝。estimate 是对当前持久占用的只读估算，实际提交还会按其时刻回收已过期事项，无预约效力。route-inventory 查配置中当前场次和下一场次，以及各发端许可。

## 调度、投递与回执

step 以人工事件时钟推进一轮，中继先处理过期事项和结束的投递许可，然后独立按值守/普通级别、发端轮转和权重选择可放入本轮的通知；发端排队按入账顺序。普通帧累计不越过 capacity - dutyReserve；值守可使用整轮。若值守使用较多，则普通只用剩余。队列也对普通保留 dutyReserve 字节限制。该容量表示签名通知帧字节数，中继授权和回执文件是独立控制材料，其开销不计入这项口径。每轮的时刻须严格递增。单件必须能装进该级别的一轮预算。

每件送出是 `{dispatch,message}`，带中继签署的尝试序号、轮次、起止时刻、通知摘要和记账字节。期限在消息原有效期内，最多 30000 毫秒。deliver 由独立收件台验证原件、路由许可和每次投递的时效，再写入独立的持久事实并生成签名回执。相同通知摘要只接纳一次，此后重投即便使用新尝试也返回当初的原回执。settle 由中继核对具体尝试和签收时刻，迟到原回执可确认已实际发生的接收；曾经重试的每次投递仍计入字节账。

状态包括 queued（等待）、inflight（在途）、delivered（已获得回执）、expired（过期无已知回执）、unconfirmed（达到重试限制但暂无回执）。重试上限五次。没有回执不意味着下游一定没收；已存下游材料可晚回，更新实际状态。

recover-dispatch 重取指定摘要/尝试的完整原件，pending-returns 查询收件端的签名材料，deliver-batch 和 collect-receipts 分别接受 bundles 或 receipts 数组。各项独立持久处理。reconcile 显示需等待、查询或可能重试的事项。状态报告显示当前所见事实。

## 查证与安全边界

status、jobs、attempts、rounds、history、queue-by-peer、stream-metrics、accounting、lane-summary 提供逐轮、逐发端、逐场次、流缓存和业务日志的查询。累计已入账字节、已确收字节和实际重试传输字节分别统计。evidence 导出原始签名、尝试及所获回执，verify 只核对所附证据，不证明操作者所设时钟是真实时刻，也不证明没有缺失其余记录。

gateway-audit 检查原件、索引、尝试、回执和每轮预算。sink-audit 检查独立收件事实。操作者以本地可信方式保存配置、私钥和数据库。feed 的发端参数代表运营端已绑定的输入通道，实际身份仍由签名验证。本地工具模拟收发端交付，不负责网络传输或真实现场设备控制。

## 业务代码

wire 负责认证及分块编解码；market 管登记、权限、时钟和入账队列；forward 管调度许可、真实收件及回执；ops 查阅即时报表、恢复用途及独立证据。tools 下是离线入口验收和合成负载。
