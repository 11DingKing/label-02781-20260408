# P2P Punch - 虚拟局域网打洞工具 设计文档

## 1. 系统架构

```mermaid
flowchart TD
    subgraph Server["中继/信令服务器模式"]
        S1[TUI 界面] --> S2[信令服务]
        S2 --> S3[Peer 注册表]
        S2 --> S4[打洞协调器]
        S4 --> S5[UDP Socket]
    end

    subgraph Client["客户端模式"]
        C1[TUI 界面] --> C2[连接管理器]
        C2 --> C3[NAT 打洞引擎]
        C3 --> C4[UDP Socket]
        C2 --> C5[虚拟网卡 TUN]
        C5 --> C6[IP 包转发]
    end

    S5 <-->|"信令 + 心跳 (< 3KB/min/peer)"| C4
    C4 <-->|"P2P 直连"| C4_2[对端 Client UDP]
    C5 <-->|"虚拟局域网流量"| C5_2[对端 TUN]
```

## 2. 核心模块

### 2.1 信令协议 (Signaling Protocol)
- 基于 UDP 的轻量信令，每条消息 < 128 bytes
- 心跳间隔 30s，每次 ~50 bytes，每分钟 ~100 bytes
- 消息类型：Register, Heartbeat, PunchRequest, PunchResponse, PeerList, Disconnect

### 2.2 NAT 打洞 (UDP Hole Punching)
- 客户端向服务器注册，获取公网 IP:Port 映射
- 服务器协调两个客户端互相发送 UDP 包完成打洞
- 支持 Full Cone / Restricted Cone / Port Restricted Cone NAT
- Symmetric NAT 通过 STUN-like 双端口探测自动检测，检测到后直接使用服务器中继模式
- **STUN-like NAT 类型检测**：客户端注册后，从两个不同本地端口向信令服务器发送 NatDetect 消息，服务器回复各自观测到的公网地址（NatDetectResult）。若两次观测的外部端口相同，判定为 Cone NAT（可打洞）；若端口不同，判定为 Symmetric NAT（仅中继）。
- Cone NAT 场景：发送 5 次 Punch 消息（间隔 150ms），等待 PunchAck，超时 2 秒回退中继
- Symmetric NAT 场景：跳过打洞尝试，直接使用服务器中继，TUI 显示 "Mode: Relay"

### 2.3 虚拟局域网 (Virtual LAN)
- 使用 TUN 虚拟网卡创建虚拟子网 10.7.0.0/24
- 服务器仅负责信令/中继，不创建 TUN 设备，不分配自身虚拟 IP，不参与虚拟子网
- 客户端从 10.7.0.2 起依次分配虚拟 IP（由服务器分配，但服务器自身无 VIP）
- 完整 IP 包通过 P2P UDP 隧道转发（非简化协议）
- 支持最多 50 个节点
- 需要 root/管理员权限创建 TUN 设备
- TUN 创建失败时降级为仅信令模式（TUI 显示 [TUN:OFF]）

### 2.4 流量控制
- **信令限速（~3KB/min 服务器总量）**：服务器对所有出站信令流量（RegisterAck、PeerList、HeartbeatAck、PunchNotify、NatDetectResult）使用单一全局令牌桶限速，总量约 3KB/min，不随在线人数线性增长
- 客户端心跳发送使用独立的客户端信令限速器（1KB/min）
- 心跳包：~100 bytes/min；Peer 列表同步：~500 bytes/min（50 peers）
- **注意**：3KB/min 是服务器全局信令总量限额，50 人满载时服务器信令输出仍保持在 ~3KB/min
- **P2P 直连游戏数据：不限速**，直接在客户端之间传输，不经过服务器
- **中继限速（512KB/min per peer）**：Symmetric NAT 回退中继时按 Peer 独立限速 512KB/min（≈8.5KB/s），足以支持大多数实时游戏协议（典型游戏包：20-60 packets/s × 50-200 bytes = 1-12 KB/s）
- 所有限速采用令牌桶算法，Peer 断开时自动清理中继限速器

### 2.5 TUI 界面
- 基于 ratatui + crossterm
- 模式切换：服务器 / 客户端
- 服务器模式：显示在线 Peer 列表、流量统计、日志
- 客户端模式：输入服务器 IP、显示连接状态、Peer 列表、虚拟 IP、TUN 状态、中继模式标识
- 实时显示：
  - `[TUN:ON/OFF]`：虚拟网卡状态
  - `Mode: P2P/Relay`：连接模式（直连或中继）
  - 延迟显示（打洞成功时）

## 3. 消息格式

```
[1 byte: msg_type][2 bytes: payload_len][N bytes: payload]
```

| MsgType | Value | Payload |
|---------|-------|---------|
| Register | 0x01 | peer_name (UTF-8) |
| RegisterAck | 0x02 | assigned_vip (4 bytes) + peer_id (4 bytes) |
| Heartbeat | 0x03 | peer_id (4 bytes) |
| HeartbeatAck | 0x04 | (empty) |
| PeerList | 0x05 | count (2 bytes) + [peer_id + vip + public_addr]* |
| PunchRequest | 0x06 | target_peer_id (4 bytes) |
| PunchIntro | 0x07 | peer_public_addr (6 bytes) + peer_vip (4 bytes) |
| PunchAck | 0x08 | peer_id (4 bytes) |
| Data | 0x09 | raw IP packet |
| Disconnect | 0x0A | peer_id (4 bytes) |

## 4. UI/UX 规范

- TUI 配色：深色背景 (#1a1a2e)，主色调青色 (Cyan)，警告黄色，错误红色
- 边框：圆角 Unicode 边框
- 布局：上方标题栏 + 中间主内容区（左右分栏）+ 下方状态栏
- 日志区域：滚动显示，带时间戳和级别着色
- 状态指示：
  - `[TUN:ON]` 绿色：虚拟网卡正常
  - `[TUN:OFF]` 红色：虚拟网卡未创建
  - `Mode: P2P` 绿色：直连模式
  - `Mode: Relay` 黄色：中继模式（Symmetric NAT）

## 5. 实现细节

### 5.1 TUN 设备管理
- 使用 `tun` crate 创建跨平台虚拟网卡
- Linux：packet_information=false，避免额外头部
- macOS：设置 destination 地址
- 权限检查：需要 root/sudo 运行
- 失败降级：TUN 创建失败时仍可使用信令功能

### 5.2 IP 包转发
- 从 TUN 读取完整 IPv4 包
- 解析目标 IP，查找对应 Peer
- P2P 模式：直接发送到 Peer 公网地址
- Relay 模式：通过服务器转发
- 服务器中继：解析 Data 消息，转发到目标 Peer

### 5.3 Symmetric NAT 检测
- **STUN-like 双端口探测**：客户端注册成功后，从主 socket 和临时 socket 分别向信令服务器发送 NatDetect 消息
- 服务器收到 NatDetect 后，回复 NatDetectResult 包含观测到的客户端公网 IP:Port
- 客户端比较两次观测结果：
  - 相同 IP + 相同端口 → Cone NAT（Full/Restricted/Port Restricted），可打洞
  - 相同 IP + 不同端口 → Symmetric NAT，端口映射随目标变化，打洞必然失败
  - 不同 IP → 极端情况，视为 Symmetric NAT
- Cone NAT 场景：正常执行打洞流程（5 次 Punch，间隔 150ms，2 秒超时）
- Symmetric NAT 场景：收到 PunchNotify 时直接跳过打洞，立即启用 relay_mode
- TUI 显示：`Mode: Relay` 黄色标识
- **协议扩展**：新增 NatDetect (0x0C) 和 NatDetectResult (0x0D) 消息类型

### 5.4 依赖项
- `tun = "0.6"`：TUN/TAP 虚拟网卡
- `pnet = "0.35"`：IP 包解析和构造
