# HTTP/2 单连接多路复用流控联调

内网制品站场景的可运行演示：**一条 HTTP/2（明文 h2c）连接并发传输多份文件**，
收发两端均基于 Python [`h2`](https://python-hyper.org/projects/h2/) 库手写，
联调页用 Flask 实现，支持 `docker compose` 一键启动。

## 演示的核心行为

1. 内置两份均 **大于 64 KiB** 的文件（`file-a` 120,000 字节、`file-b` 200,000 字节，
   构建时由 `sender/generate_files.py` 确定性生成并附 SHA-256 清单）。
2. 接收端在**同一条 TCP/h2 连接**上开两路流下载：
   - 流 1（file-a）：自动消费，DATA 到达即写盘并回 `WINDOW_UPDATE`；
   - 流 3（file-b）：**从暂停状态开始**，DATA 只进内存缓冲，不写盘、不回窗口。
3. 接收端**每路最多暂存 64 KiB 未消费正文**——通过把流的初始接收窗口
   （`SETTINGS_INITIAL_WINDOW_SIZE`）设为 65536，由 h2 流控硬性保证，
   暂停流收满 64 KiB 后流窗口耗尽为 0，发送端在该流上阻塞。
4. 停读一路期间，**运维仍可在同一条连接上把另一份文件完整下载**
   （连接级窗口独立于流窗口，多路互不阻塞）。
5. 发送端按 **连接级窗口与流级窗口的最小值**限量读文件、发 DATA，
   绝不窗口外预读；窗口不足时线程挂起等 `WINDOW_UPDATE`。
6. 「继续」沿**原流**消费缓冲、收齐剩余 DATA，做整文件 SHA-256 校验；
   「取消」对该流发 `RST_STREAM`，释放缓冲与文件句柄，**连接保持可用**，
   可立即在同一连接上开新流下载。
7. 页面实时显示每路流的**已消费字节、待消费（缓冲）字节、接收窗口余量和
   SHA-256 校验结果**，并提供已完成文件的下载入口。
8. **复位立即生效、可马上开始下一轮**：复位不等待旧连接收尾，旧连接迟到的
   断开消息按「连接代际号」丢弃，绝不会关掉新一轮的连接；旧一轮发出的
   「继续/取消」请求若在复位后才到达，页面提示**操作已过期**，新一轮同号流
   保持原状（同号流号会复用，轮次号用于隔离两轮操作）。

## 目录结构

```
.
├── docker-compose.yml        # sender + receiver 两个服务
├── sender/
│   ├── Dockerfile
│   ├── requirements.txt      # h2
│   ├── generate_files.py     # 生成两份 >64KiB 文件 + manifest.json
│   └── h2_server.py          # h2c 发送端：连接/流双窗口限量发送
├── receiver/
│   ├── Dockerfile
│   ├── requirements.txt      # flask + h2
│   ├── h2_client.py          # h2c 接收端：单连接多流、64KiB/流缓冲、暂停/继续/取消
│   ├── app.py                # Flask 联调页与 JSON API
│   └── templates/index.html  # 状态面板（自动 1s 轮询）
└── tests/
    ├── e2e_test.py           # 36 项端到端断言
    ├── reset_race_test.py    # 复位竞态回归：旧断开不误伤新连接、过期请求隔离
    └── frame_stress_test.py  # 帧级单连接验证 + 4 路并发/取消压力测试
```

## 用 docker compose 启动

```bash
docker compose up --build
# 打开 http://localhost:5000
```

- `sender` 监听容器内 8080（h2c，不对宿主机暴露）；
- `receiver` 监听 5000 并映射到宿主机，页面与 API 都在这里；
- compose 为 `sender` 配置了 TCP 健康检查，`receiver` 会等发送端真正开始
  监听后再启动（`depends_on: condition: service_healthy`），避免首次打开页面
  时连接被拒；接收端也有 `/api/status` 健康检查。

页面操作顺序建议：

1. 点 **启动演示（同一连接开两路）**；
2. 观察流 3 缓冲撑到 65,536、流接收窗口余量变 0，而流 1 已完成、哈希一致；
3. 点流 3 的 **继续（沿原流收齐）**，文件收齐后 SHA-256 显示一致，可下载；
4. 复位后再启动，点流 3 的 **取消（RST_STREAM）**，再用顶部
   **同连接新开 file-a/file-b 流**，验证连接未断、新流可完整下载；
5. 反复点 **复位** 后立刻点 **启动演示**：上一轮的断开消息晚到也不会关掉
   新连接，新一轮可立即开始；若在复位瞬间抢先点了「继续/取消」，复位后
   才到达的请求会提示 **操作已过期**，新一轮同号流保持暂停原状。

## 本机不使用 Docker 运行

需要 Python 3.11+，并安装 `h2`、`flask`：

```bash
pip install -r sender/requirements.txt -r receiver/requirements.txt

# 终端 1：发送端
export H2DEMO_DATA_DIR=/tmp/h2demo-data H2DEMO_SENDER_HOST=127.0.0.1 H2DEMO_SENDER_PORT=8080
python sender/generate_files.py
python sender/h2_server.py

# 终端 2：接收端 + 页面
export H2DEMO_SENDER_HOST=127.0.0.1 H2DEMO_SENDER_PORT=8080 \
       H2DEMO_DOWNLOAD_DIR=/tmp/h2demo-downloads
python receiver/app.py
# 打开 http://localhost:5000
```

## 运行测试

```bash
# 端到端（自动起停发送端，含 Flask API 冒烟，36 项断言）
python tests/e2e_test.py

# 复位竞态回归（旧断开不关新连接、过期请求隔离，32 项断言）
python tests/reset_race_test.py

# 帧级抓包 + 4 路并发取消压力测试
python tests/frame_stress_test.py

# 或一次跑完
bash tests/run_all.sh
```

## HTTP API 速览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/start` | 单连接开两路（file-a 自动 / file-b 暂停） |
| `POST` | `/api/resume/<stream_id>` | 继续暂停流，沿原流收齐并校验；body 可带 `{"generation":N}`，轮次不符返回 409 |
| `POST` | `/api/cancel/<stream_id>` | RST_STREAM 取消，释放缓冲/句柄，连接保持；同样校验 `generation` |
| `POST` | `/api/open` | body `{"file_name":"file-a"}`，同连接新开一路 |
| `POST` | `/api/reset` | 关闭连接、清空所有流、轮次 +1，下次启动重新建连（立即生效） |
| `GET` | `/api/status` | 全部流的消费/缓冲/窗口/哈希状态、当前 `generation` 与事件日志 |
| `GET` | `/download/<stream_id>` | 下载该流落盘的完整文件 |

## 关键设计说明

- **每流 64 KiB 上限怎么保证**：接收端在 h2 握手时下发
  `SETTINGS_INITIAL_WINDOW_SIZE = 65536`（仅对之后新建的流生效），
  暂停期间不调用 `acknowledge_received_data`，对端的可发送配额随 DATA 递减到 0。
- **连接窗口为何是 1 MiB**：连接级接收窗口为多路共享，必须大于单流上限，
  否则两路会互相挤占配额；单路 64 KiB 的约束仍完全由流窗口保证。
- **发送端双窗口取 min**：每轮先读
  `outbound_flow_control_window`（连接级）与 `local_flow_control_window(id)`（流级），
  按二者最小值决定本次 `read()` 与 `send_data()` 的块大小，窗口为 0 时
  释放锁、等待 `WindowUpdated` 事件唤醒。
- **窗口读数口径**：接收端页面的「流接收窗口余量」读取 h2 流对象的
  `inbound_flow_control_window`（接收视角）；注意 h2 的
  `local_flow_control_window()` 是发送视角的出站窗口，二者含义不同。
- **取消的释放语义**：发送端收到 `RST_STREAM` 后停止该流线程、关闭文件句柄；
  接收端清空 `bytearray` 缓冲、关闭落盘句柄，连接与其余流不受影响。
- **复位的代际隔离**：每次建连递增「连接代际号」，读帧线程与事件处理只认
  自己那一代连接。复位时先 `shutdown` 旧 socket 唤醒旧读线程，并立即作废
  旧代际号；旧线程随后醒来处理的断开/迟到帧会因代际不符被丢弃，因此
  **不会关闭复位后新建的连接**，也就无需等待旧连接收尾即可开始下一轮。
- **轮次隔离过期操作**：每次复位递增 `generation`，`/api/status` 下发，
  页面在「继续/取消」请求中带回。复位前发出的请求若在复位后才到达，
  服务端以 `409 + expired=true` 拒绝并提示「操作已过期」，本轮复用的同号流
  （流号从 1 重新开始）保持暂停/原状，不会被旧操作误改。
