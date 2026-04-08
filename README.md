# P2P Punch - 虚拟局域网打洞工具

## 重要说明

本工具创建 TUN 虚拟网卡以实现完整 IP 包隧道，需要 root/管理员权限运行。

## 快速启动

### 方式一：Docker 一键启动（推荐用于质检测试）

```bash
docker-compose up --build -d
```

服务器将在 UDP 9900 端口启动，并自动加载 5 个中文演示用户（张伟、李娜、王强、赵敏、陈磊），无需手动注册。

查看服务器日志：
```bash
docker logs -f p2p-punch-server
```

停止服务：
```bash
docker-compose down
```

### 方式二：本地编译运行（支持 TUI 界面）

```bash
# 1. 安装 Rust（如果没有）
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# 2. 编译
cd backend
cargo build --release

# 3. 统一 TUI 模式（推荐）— 在界面内切换服务器/客户端模式
sudo ./target/release/p2p-punch

# 4. 也可以直接通过子命令启动：

# 服务器模式（TUI + 演示数据）
sudo ./target/release/p2p-punch server --demo

# 服务器模式（指定端口）
sudo ./target/release/p2p-punch server --port 9900

# 服务器模式（无 TUI，适合后台运行）
sudo ./target/release/p2p-punch server --port 9900 --no-tui

# 服务器模式（无 TUI + 演示数据，与 Docker 行为一致）
sudo ./target/release/p2p-punch server --port 9900 --no-tui --demo

# 客户端模式（需要 root 以创建 TUN 设备）
sudo ./target/release/p2p-punch client --server <服务器IP>:9900 --nickname "你的名字"

# 如果服务器使用默认端口 9900，可以省略端口：
sudo ./target/release/p2p-punch client --server <服务器IP> --nickname "你的名字"
```

## 质检测试指南

### 环境要求

- Docker 和 docker-compose 已安装
- 本地测试客户端需要 Rust 工具链和 root 权限

### 测试步骤

#### 1. 一键启动服务器（Docker）

```bash
docker-compose up --build -d
```

启动后确认服务运行：
```bash
docker logs p2p-punch-server
```

预期输出包含：
```
张伟 (10.7.0.2) 已上线 [演示数据]
李娜 (10.7.0.3) 已上线 [演示数据]
王强 (10.7.0.4) 已上线 [演示数据]
赵敏 (10.7.0.5) 已上线 [演示数据]
陈磊 (10.7.0.6) 已上线 [演示数据]
已加载 5 个演示用户
Server started on 0.0.0.0:9900
```

#### 2. 连接客户端测试

在本地编译后，启动两个客户端连接 Docker 服务器：

终端 A：
```bash
sudo ./backend/target/release/p2p-punch client --server 127.0.0.1:9900 --nickname "测试员甲"
```

终端 B：
```bash
sudo ./backend/target/release/p2p-punch client --server 127.0.0.1:9900 --nickname "测试员乙"
```

#### 3. 验证功能清单

| 序号 | 测试项 | 操作 | 预期结果 |
|------|--------|------|----------|
| 1 | 服务器启动 | `docker-compose up --build -d` | 容器正常运行，日志显示演示用户上线 |
| 2 | 演示数据 | 查看 docker logs | 5 个中文昵称用户已加载，虚拟 IP 从 10.7.0.2 起分配 |
| 3 | 客户端注册 | 启动客户端连接服务器 | TUI 显示 `[Connected]`，分配虚拟 IP |
| 4 | Peer 列表 | 客户端 TUI 查看 | 可看到演示用户和其他在线客户端 |
| 5 | 打洞请求 | 选中 Peer 按 `P` 或 `Enter` | 日志显示 Punch request sent |
| 6 | TUN 设备 | 观察 TUI 状态栏 | 有 root 权限时显示 `[TUN:ON]`，否则 `[TUN:OFF]` |
| 7 | 断开连接 | 按 `Q` 退出客户端 | 客户端正常退出，服务器日志显示断开 |
| 8 | 流量限制 | 观察 TUI 底部状态栏 | 显示 `[Relay: OK]` 和 `[Signal: ≤3KB/min]` |

#### 4. 自动化测试

```bash
cd backend
cargo test
```

共 44 项测试：33 项单元测试 + 11 项集成测试。

查看 50 人压测流量报告：
```bash
cd backend
cargo test test_50_peers_steady_state_traffic -- --nocapture
```

预期输出：
```
=== 50-Peer Steady-State Traffic Report ===
Peers: 50
Heartbeat cycle (30s): sent 1342 bytes, received 500 bytes
HeartbeatAcks received: 50/50
Estimated per-minute total: 3684 bytes (3.60 KB/min)
Verdict: PASS (target: ~3KB/min, limit: 5KB/min)
===========================================
```

#### 5. 清理环境

```bash
docker-compose down
```

## 流量控制与 "约 3KB/min" 指标说明

### 指标定义

题目要求 "每分钟约 3KB 流量消耗，支持约 50 人"。本项目将此理解为：

> 50 人稳态运行时，服务器总流量（入站 + 出站）约 3KB/min。

这不是一个硬性限流阈值，而是通过协议设计使稳态流量自然落在此范围内。

### 稳态流量计算

50 人在线、无 join/leave/punch 事件时的纯心跳流量：

| 方向 | 消息类型 | 单次大小 | 频率 | 50人每分钟 |
|------|----------|----------|------|-----------|
| 入站 | Heartbeat | ~22 bytes | 每 30 秒/人 | 50 × 2 × 22 = 2200 bytes |
| 出站 | HeartbeatAck | ~14 bytes | 每 30 秒/人 | 50 × 2 × 14 = 1400 bytes |
| **合计** | | | | **3600 bytes ≈ 3.5 KB/min** |

### 实测数据

集成测试 `test_50_peers_steady_state_traffic` 实测结果：

```
50 peers × 1 heartbeat cycle (30s):
  入站: 1342 bytes, 出站: 500 bytes
  外推每分钟: 3684 bytes ≈ 3.60 KB/min
  结论: PASS
```

### 非稳态事件

以下事件会产生短暂流量突发，但均摊后对每分钟总量影响极小：

| 事件 | 流量 | 频率 |
|------|------|------|
| PeerList 广播 | ~2KB × N peers | 仅在 join/leave 时 |
| RegisterAck | ~50 bytes | 仅在注册时 |
| PunchNotify | ~60 bytes × 2 | 仅在打洞请求时 |
| NatDetectResult | ~30 bytes | 仅在 NAT 检测时 |

### 安全网限速器

服务器设有全局信令限速器作为安全网，防止异常客户端刷包：
- 补充速率: 5KB/min（略高于稳态 3.5KB/min，给偶发事件留余量）
- 突发容量: 8KB（足以容纳一次 PeerList 广播 + 若干注册/打洞请求）

### 流量分层

| 流量类型 | 限速策略 | 说明 |
|----------|----------|------|
| 信令（心跳/注册/打洞协调） | 服务器全局 ~5KB/min 安全网 | 稳态自然 ~3.5KB/min |
| P2P 直连游戏数据 | 不限速 | 不经过服务器 |
| 中继游戏数据（Symmetric NAT） | 512KB/min per peer | ≈8.5KB/s，足以支持实时游戏 |

## 模式切换

不带子命令直接运行 `sudo ./target/release/p2p-punch` 将进入统一 TUI 模式选择界面：

- 使用 ↑↓ 或 Tab 在"Server Mode"和"Client Mode"之间切换
- 按 Enter 确认后输入参数（服务器端口 / 服务器地址+昵称）
- 退出服务器或客户端后自动返回模式选择界面，可切换到另一模式
- 按 Q 或 Esc 退出

## Services

| 服务 | 端口 | 协议 | 说明 |
|------|------|------|------|
| P2P Punch Server | 9900 | UDP | 信令/中继服务器 |

## 演示数据说明

使用 `--demo` 参数启动服务器时，会自动加载以下模拟用户：

| 昵称 | 虚拟 IP | 模拟公网地址 |
|------|---------|-------------|
| 张伟 | 10.7.0.2 | 203.0.113.10:9900 |
| 李娜 | 10.7.0.3 | 198.51.100.22:9900 |
| 王强 | 10.7.0.4 | 192.0.2.55:9900 |
| 赵敏 | 10.7.0.5 | 203.0.113.88:9900 |
| 陈磊 | 10.7.0.6 | 198.51.100.77:9900 |

这些用户使用 RFC 5737 文档专用 IP 地址段，不会产生实际网络通信。真实客户端连接后会从 10.7.0.7 起分配虚拟 IP。

> 注意：演示用户不会发送心跳，超过 90 秒后会被服务器自动清理。这是正常行为，用于验证心跳超时机制。

## 测试账号

本项目无需账号系统。启动客户端时通过 `--nickname` 参数设置显示名称即可。

## 使用说明

### 场景：两个人联机玩游戏

假设 A 有公网 IP（或云服务器），B 和 C 想联机：

1. A 启动服务器模式（需要 root）：
   ```bash
   sudo ./p2p-punch server --port 9900
   ```

2. B 启动客户端，连接 A（需要 root）：
   ```bash
   sudo ./p2p-punch client --server A的IP:9900 --nickname "玩家小明"
   ```

3. C 启动客户端，连接 A（需要 root）：
   ```bash
   sudo ./p2p-punch client --server A的IP:9900 --nickname "玩家小红"
   ```

4. B 在 TUI 中看到 C 出现在 Peer 列表，用方向键选中 C，按 `P` 或 `Enter` 发起打洞

5. 打洞成功后，B 和 C 之间建立 P2P 直连，虚拟 IP 互通（如 B=10.7.0.2, C=10.7.0.3）

6. 在游戏中使用对方的虚拟 IP 进行联机（例如：`ping 10.7.0.3`）

### NAT 类型支持

- Full Cone / Restricted Cone / Port Restricted Cone NAT：自动 P2P 直连
- Symmetric NAT：STUN-like 探测自动识别，直接使用服务器中继模式（TUI 显示 "Relay"）

### TUI 快捷键

| 按键 | 功能 |
|------|------|
| `↑` / `↓` / `k` / `j` | 选择 Peer |
| `P` / `Enter` | 向选中 Peer 发起打洞 |
| `D` | 断开与选中 Peer 的 P2P 连接 |
| `Q` / `Esc` | 退出 |

### 自动化测试

```bash
cd backend
cargo test
```

共 44 项测试（33 单元 + 11 集成），覆盖：
- 协议编解码、消息类型映射（14 项）
- 速率限制器行为（5 项）
- 地址验证、数据分片（5 项）
- 服务端注册/心跳/打洞协调/Peer 广播/断开清理（5 项）
- 全局信令限速验证（1 项）
- 中继转发与中继限速（2 项）
- NAT 检测（1 项）
- **50 人并发稳态流量压测**（1 项）— 实测 3.60 KB/min，验证 "约 3KB/min" 指标

### 架构说明

```
┌─────────────┐     UDP 信令      ┌─────────────────────────────┐
│  Client B   │◄──────────────────►│   Server A（信令/中继）      │
│  10.7.0.2   │                    │   公网 IP，无 TUN，无 VIP    │
│  [TUN:ON]   │                    │                             │
└──────┬──────┘                    └──────────────┬──────────────┘
       │                                          │
       │  P2P 直连（打洞后，不经过服务器）           │ UDP 信令
       │  或 Relay（Symmetric NAT，经服务器转发）   │
       │                                          │
┌──────┴──────┐                    ┌──────────────┴──────────────┐
│  Client C   │◄──────────────────►│   Server A                  │
│  10.7.0.3   │     UDP 信令      │                             │
│  [TUN:ON]   │                    │                             │
└─────────────┘                    └─────────────────────────────┘
```

项目标签：label-02781
