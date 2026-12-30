# Independent Node Monitor

独立的代理节点稳定性监测工具。面向 Linux + NetworkManager + Mihomo，以真实 HTTPS 请求评估同一批节点，不改变现有 FlClash/Mihomo 的规则、端口或选择状态。

## 监测口径

- 24 小时固定活动，10 分钟一个计划时段（共 144 个）。每轮对所有支持的节点先后进行 Google、OpenAI 两项测试；最多四个并行节点任务，探针全局节流。Wi-Fi 不可用的时段记为未测试，已经失效的时段不补跑。
- Google：`https://www.google.com/generate_204`，204、无重定向且空响应为通过。
- OpenAI：`https://api.openai.com/v1/models`，不携带 API key。只有符合预期的鉴权 401 JSON 才判定 API 入口可达；403、429、挑战页、HTTP 异常、TLS 错误和超时单独记录。这不是登录、模型调用或 ChatGPT 对话验证。
- 下载：Cloudflare speed 端点，固定 1 MiB，拒绝压缩、错误状态及长度不符的响应。首轮最多 8 个、其余轮次最多 2 个，优先覆盖尚未测速的节点，再抽样复测候选。按名称中的倍率保守预留 24 小时 160 MiB 测速负载；失败也计入预留。此上限不包含探针、协议开销或供应商实际计费，不代表线路理论满速。
- 排名以同轮双站通过率的 Wilson 置信下界为主，再比较最长/最近连续失败、P95 总耗时、下载速度和倍率。样本不足 20 轮或覆盖不足 12 小时标为暂定，不应据此判断长期稳定性。下载无样本时显示空值。

## 目录和前提

```text
source checkout/             # 仅通用代码
  prepare.py
  monitor.py
  supervisor.py
  deploy/
  tests/
private state/               # 禁止进入 Git，0700
  nodes.json
  bin/mihomo                 # 用户自行获取的受信任 Linux 核心
  core/config.yaml           # 私有节点及认证信息，0600
  campaign.json
  monitor.sqlite3
  summary.json
  samples.csv
  rank-24h.csv
  rank-7d.csv
```

系统需要 Python 3.11+（Linux）、NetworkManager/nmcli、iproute2 和支持独立 listener `proxy` 绑定的 Mihomo。安装与本机架构匹配的官方 Mihomo，检查发行说明、来源和校验值。Python 监测运行本身使用标准库；准备配置需要 PyYAML。Debian 若缺少 venv 的 pip 支持，可安装 python3-venv 或使用已安装的 uv 创建独立虚拟环境。

## 配置及启动

1. 从自己的客户端导出已经展开的本地 Clash YAML，其中顶层 `proxies` 是节点列表。不要在仓库内放订阅文件或订阅 URL。仅转换直接 Trojan 节点（TCP/WS/gRPC）；其他协议会跳过，链式代理、未知字段和不安全标签会拒绝，避免误测。源策略组、provider、规则、TUN 不会被继承。
2. 创建私有状态目录和准备配置。示例中 `INPUT`、`STATE` 为本机路径，按实际情况替换：

   ```bash
   umask 077
   python3 -m venv ~/.local/venvs/independent-node-monitor
   ~/.local/venvs/independent-node-monitor/bin/pip install -r requirements.txt
   export NODE_MONITOR_STATE="$HOME/.local/state/independent-node-monitor"
   export NODE_MONITOR_INTERFACE=wlo1
   INPUT=/path/outside/git/expanded-clash.yaml
   ~/.local/venvs/independent-node-monitor/bin/python prepare.py "$INPUT"
   install -d -m 700 "$NODE_MONITOR_STATE/bin"
   install -m 700 /path/to/verified/mihomo "$NODE_MONITOR_STATE/bin/mihomo"
   "$NODE_MONITOR_STATE/bin/mihomo" -t -d "$NODE_MONITOR_STATE/core" -f "$NODE_MONITOR_STATE/core/config.yaml"
   ```

   需要不同 DNS 时，可在 prepare.py 指定一或多个 `--dns` IPv4 地址（这些地址必须能通过指定 Wi-Fi 使用）；`--unknown-factor` 默认为保守的 10 倍。默认 21999 为独立控制器端口，22001 起每节点独立 HTTP 入站；使用前检查无端口冲突。prepare 拒绝覆盖已有活动数据。创建新活动时使用新的私有状态目录。
3. 必须启用系统级 systemd 的出口限制，而不是直接裸跑长期任务。复制 `deploy/independent-node-monitor.service.example` 为系统 unit，替换用户名、源码安装路径及可写状态目录；在私有、0600 的 `/etc/independent-node-monitor.env` 填写以下变量（占位内容需替换）：

   ```ini
   NODE_MONITOR_STATE=/path/to/private-state
   NODE_MONITOR_INTERFACE=wlo1
   NODE_MONITOR_WIFI_PROFILE="your-NetworkManager-connection-name"
   NODE_MONITOR_CLOCK_OFFSET=0
   NODE_MONITOR_CLOCK_UNCERTAINTY=0
   ```

   Wi-Fi connection name 应从本机 NetworkManager 核实。时钟偏差默认 0，确认系统 UTC epoch 确实偏差后才按“本机 epoch 减真实 UTC epoch”的秒数校正，不修改系统时钟；同一次启动以 CLOCK_BOOTTIME 计时。重启后依赖记录的 UTC 偏移，应核验时钟正确。
4. 检查内核与 systemd 支持并实际强制 `RestrictNetworkInterfaces=lo wlo1`。若配置其他无线接口，unit 中也必须同步修改。Mihomo 全局及节点出口绑定、显式 Wi-Fi DNS、localhost-only 监听是另一层保护。请先验证只有目标接口产生测试流量，且 Wi-Fi 断开时不会走有线；验证不通过则不要启动活动。配置禁止 fallback/direct 接管，不通过宿主系统 DNS。参考 [Mihomo listeners](https://wiki.metacubex.one/en/config/inbound/listeners/) 与 [systemd.resource-control](https://www.freedesktop.org/software/systemd/man/257/systemd.resource-control.html)。

   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now independent-node-monitor.service
   systemctl status independent-node-monitor.service
   journalctl -u independent-node-monitor.service --since today --no-pager
   ```

   服务故障重启会读取已有 campaign，而不是重新开始 24 小时；普通停止使用 `sudo systemctl stop independent-node-monitor.service`。活动达到截止后结束，不能通过再次启动已经完成的原活动继续采样。不再需要开机运行时，执行 `sudo systemctl disable --now independent-node-monitor.service`。

   监听仅绑定 localhost，控制器随机 secret；当前 HTTP 测试入站不带身份认证，因此仅适用于本地用户都可信的测试机器。不开放端口到局域网，不把真实配置交给第三方。

## 查看报告

`summary.json` 提供最近状态、活动进度及排名摘要，`samples.csv` 提供逐条状态和耗时，`rank-24h.csv` 提供全量排名。一次 24 小时活动的 `rank-7d.csv` 只反映该活动覆盖的实际样本，并非七天实测。SQLite 为本地权威记录；复制活跃数据库需使用 SQLite backup，而不是单独复制主 DB 文件。

这些数据可以包含私人节点名称、网络名、时间及本地接口状态，不应公开。真实运行日志也不纳入 Git。节点配置、订阅、密码、数据库、报告、可执行核心均不发布。

## 开发与验证

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

回归测试只用合成节点、临时数据库和模拟 HTTP，CI 不进行真实联网测速，不使用真实订阅或 OpenAI key。新提交须逐项审查 staged 文件，并扫描凭据、订阅 URL、私有配置和报告，禁止无审查的全目录提交。Mihomo 版本、实机接口约束和网络行为的集成验证需在用户授权的独立测试设备上完成。
