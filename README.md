# Independent Node Monitor · 节点稳定性测试工具

面向 Linux / Debian 的独立节点质量测试、评分和报告工具。**只测节点，不做代理客户端、订阅管理、自动切换或局域网流量转发。** 使用成熟 Mihomo 作为测试传输核心，不读取或修改正在使用的代理客户端的运行状态。

## 功能与判定

| 指标 | 说明 |
|---|---|
| 网站连通 | Google HTTPS GET 204、OpenAI API `/v1/models` 未认证请求返回预期 401 鉴权 JSON；分别记录请求成功率、403、429、TLS 异常和超时。 |
| 时延 | 代理连接、CONNECT 与 TLS 的合计耗时；收到完整响应头的时间（非严格首字节）、完整请求耗时；成功样本 P50/P95/P99、时延波动及连续失败样本数。少样本分位数仅供参考。 |
| 下载 | Cloudflare 固定字节测量窗口，校验 HTTP 状态、收到的字节数及存在的 Content-Length、单并发，记录 Mbps 中位数及波动。短样本并非极限带宽。 |
| ICMP | 节点服务器直接路径：指定 Wi-Fi DNS，绑定 Wi-Fi 发 ICMP；已知发送/接收包数全部纳入未回包率。零回应可能屏蔽 ICMP，不等同代理端到端丢包，不扣业务分。 |
| Wi-Fi 基准 | 每站点轮一次本机信号、RSSI、可用的实测链路信息，网关 ICMP 与本机 DNS 小样本。网关不回包或跨节点异常只能提示可能的共同原因，不自动判归因。 |
| 节点入口 DNS | 每站点轮去重入口主机名，绑定 Wi-Fi 解析并记录状态、真实耗时和尝试数；IP 字面量记录不需 DNS，不把本机解析时间冒称远端代理目标 DNS。 |
| 评分 | v2 稳定分 = 70×同轮选定站点均成功率 + 30×均成功且在固定 2000 ms 阈值内完成的比例。缺测/无效不计分；进度、覆盖与证据等级独立，不再因未跑满时长打折。连续失败、P95 为同分依据。下载单列，仅在至少 3 次有效样本时分析波动，不因未测下载扣分。OpenAI API 入口可达不代表账号、登录或对话可用。 |

默认测试：网站每 **10 分钟**，下载及端点 ICMP **30 分钟独立轮次**，持续 24 小时；下载先覆盖所有预算可负担的节点，再对业务稳定性领先候选错峰复测；默认每批 2 个（不是每节点每30分钟）、1 MiB/节点、整任务 160 MiB 倍率折算预留（不含探针、协议开销或供应商实际计费）。下载预算耗尽只停下载，网站采样继续；Wi-Fi 断开不走有线。可配置任务时长、两种间隔、站点、节点范围、下载大小、节点数量及预算。任务冻结真实模板、核心和规则版本；错过的时段不补测，重启不重置截止；网站与下载有各自时间窗、不会并发争带宽。原始采样落库与派生报告分离，导出失败不抹掉有效实测。

## 架构

```text
浏览器 ── HTTP ── Web API（只读统计 + 有令牌的任务控制）
                     │
                     ├── 私有状态目录 / jobs / SQLite、CSV
                     │
                     └── 独立 queue worker（systemd 仅 lo + Wi-Fi）
                             │
                             ├── 每个节点的 localhost 固定 Mihomo 通道
                             ├── Google/OpenAI HTTPS 和下载
                             ├── 绑定 Wi-Fi 的直接 ICMP 辅助测量
                             └── 本机Wi-Fi基准、节点入口DNS（诊断）
```

已有 CLI 基线活动可以继续运行；新版 worker 等它结束且端口空闲后才领取新任务。Web 首页显示当前测试、样本覆盖、综合/AI/下载评分、排名、节点详情和历史任务，支持 CSV 导出、分时统计及证据等级，诊断数据与业务评分分离。新任务可排队或停止；管理凭据只在本地文件，浏览器只在内存保存。

## 配置安装

需要 Python 3.11+、NetworkManager、iproute2、ping（可选 ICMP）、Mihomo 官方 Linux 核心、可强制网络接口限制的 systemd。下载并校验可信 Mihomo 发行包及校验值。

1. 用户自行提供**本地、已展开的** Clash YAML（顶层 `proxies`），不要向 Git 提交它或订阅 URL。prepare 当前验证直接 Trojan（TCP/WS/gRPC）；其他协议跳过，链式代理及不安全字段拒绝。独立测试配置不继承客户端 TUN、组、生产规则或监听地址。
2. 使用私有目录：

   ```bash
   umask 077
   python3 -m venv ~/.local/venvs/independent-node-monitor
   ~/.local/venvs/independent-node-monitor/bin/pip install -r requirements.txt
   export NODE_MONITOR_STATE="$HOME/.local/state/independent-node-monitor"
   export NODE_MONITOR_INTERFACE=wlo1
   export NODE_MONITOR_WIFI_PROFILE="your-NetworkManager-profile"
   INPUT=/path/outside/git/expanded-clash.yaml
   ~/.local/venvs/independent-node-monitor/bin/python prepare.py "$INPUT"
   install -d -m 700 "$NODE_MONITOR_STATE/bin"
   install -m 700 /path/to/verified/mihomo "$NODE_MONITOR_STATE/bin/mihomo"
   "$NODE_MONITOR_STATE/bin/mihomo" -t -d "$NODE_MONITOR_STATE/core" -f "$NODE_MONITOR_STATE/core/config.yaml"
   ```

   prepare 默认 21999 控制器和 22001 起各节点 listener（仅 loopback），支持 `--dns` 及未知倍率保守值。端口需空闲。**禁止将实际 state 放进源代码仓库。**

3. 安装 Web/worker 系统服务模板 `deploy/independent-node-monitor-web.service.example` 与 `deploy/independent-node-monitor-worker.service.example`，替换实际用户名、源码安装路径、虚拟环境 Python、私有状态目录及接口。两服务之间仅共享私有状态。worker 必须设置 `RestrictNetworkInterfaces=lo wlo1`（其他接口按实际同步修改）、Wi-Fi profile、私有状态，验证断 Wi-Fi 后不回退到以太网。

   ```ini
   NODE_MONITOR_STATE=/path/to/private-state
   NODE_MONITOR_INTERFACE=wlo1
   NODE_MONITOR_WIFI_PROFILE="your-NetworkManager-profile"
   NODE_MONITOR_CLOCK_OFFSET=0
   NODE_MONITOR_CLOCK_UNCERTAINTY=0
   NODE_MONITOR_WEB_HOST=127.0.0.1
   NODE_MONITOR_WEB_PORT=18081
   NODE_MONITOR_WEB_TOKEN_FILE=/path/to/private-admin-token
   ```

   私有 0600 EnvironmentFile；令牌由本机安全生成，Web 默认 loopback，若明确允许局域网访问可绑定相应内网地址。无管理令牌时只读；写操作必须提供 Bearer token。普通 HTTP 的令牌不适合不可信网络，不要将端口对公网开放。可通过 `NODE_MONITOR_TLS_CERT` 与 `NODE_MONITOR_TLS_KEY`（两者同时配置）或 `--tls-cert`、`--tls-key` 启用服务端 HTTPS；使用客户端信任的证书，私钥仅留部署设备。

   未校准时间默认 offset=0；若实际 UTC epoch 有偏差，记录“本机 UTC 减真实 UTC”的秒数并显式校正采样时间，不改全局时钟。同一次启动以 CLOCK_BOOTTIME 锚定，系统重启依赖记录的偏移，需确认时钟准确。

   安装 unit 后：

   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now independent-node-monitor-worker.service
   sudo systemctl enable --now independent-node-monitor-web.service
   ```

   如只需要旧固定活动，保留 legacy unit `deploy/independent-node-monitor.service.example`。不能同时进行两批实际采样；worker 遇到进行中的旧活动只排队等待。测试流量只允许 Wi-Fi，不改变现有有线默认路由、系统代理或服务。

## 本地数据与维护

```text
private state/（0700）
  nodes.json                 # 本地安全节点标识
  core/config.yaml           # 私有节点认证，0600
  bin/mihomo                 # 校验过的外部二进制
  campaign.json / monitor.sqlite3 / samples.csv   # 若已有 legacy 活动
  jobs/<id>/
    job.json / config.json / campaign.json / monitor.sqlite3
    samples.csv / summary.json / rank.csv
```

SQLite 是原始权威记录。新任务的评分以任务实际选定周期和时段为准，不能把一次 24 小时数据称为真实七天榜。导出不含服务器、UUID、订阅、密码或控制器 secret；节点名称、时间和统计仍属于本地私人数据。活动数据库备份使用 SQLite backup，而非单独复制主 DB 文件。导出包含任务标识、采样时隙、轮次有效性/原因和评分版本；支持站点/下载原始记录、入口 ICMP、节点 DNS 与本机基准等 CSV。

## 开发测试

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
node --check web/app.js
```

CI 使用合成节点、临时数据库、模拟 HTTP/ICMP/DNS，不访问真实代理或 OpenAI key。真实订阅、节点配置、二进制、数据库、运行日志、结果、环境及令牌永不上传 Git。仅提交审查过的源码、模板和合成测试。参考 [Mihomo listeners](https://wiki.metacubex.one/en/config/inbound/listeners/)、[clash-speedtest](https://github.com/faceair/clash-speedtest)、[Uptime Kuma](https://github.com/louislam/uptime-kuma)、[Gatus](https://github.com/TwiN/gatus)、[systemd network interfaces](https://www.freedesktop.org/software/systemd/man/latest/systemd.resource-control.html#RestrictNetworkInterfaces=)。

**诊断边界：** 本机网关 ICMP、入口 DNS 与节点直接 ICMP 不代表代理后的网站请求。节点出口IP、TCP重传和长连接/SSE建议在可验证的专用端点或可靠的逐节点连接映射下低频、按需启用；本版不默认向第三方获取出口IP，也不模拟账号或模型对话。
