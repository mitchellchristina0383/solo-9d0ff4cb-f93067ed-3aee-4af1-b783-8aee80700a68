# CLOSE_WAIT 连接巡检服务

值班场景：TCP 连接迟迟不释放，需要确认**哪些进程还持有处于 CLOSE_WAIT 的套接字**。
本服务提供 FastAPI 巡检接口，输入一组 PID 和采样间隔，从 Linux `/proc` 采集两轮
IPv4 TCP 状态与套接字归属，输出仍被持有的 CLOSE_WAIT 连接及对应 PID/FD。

## 工作原理

每个 PID 每轮采样读取三类 procfs 信息（全程只读，不发信号、不操作 FD，对业务零干扰）：

| 路径 | 用途 |
| --- | --- |
| `/proc/<pid>/stat` | 取 `starttime`（第 22 字段）+ `comm`，用于识别 PID 换代 |
| `/proc/<pid>/net/tcp` | 该进程网络命名空间下的 IPv4 TCP 表（连接四元组、状态码、socket inode） |
| `/proc/<pid>/fd/*` | 符号链接 `socket:[inode]`，建立 socket inode → FD 列表的归属 |

判定规则：

1. **两轮均为 CLOSE_WAIT 的同一连接才输出，且只列一次**（按四元组匹配，比对两轮 inode）。
2. 持有者只列**第二轮确认仍存活且未换代**的受查 PID，并给出其持有的 FD。
3. PID 换代（同 PID 但 `starttime` 变化）或进程中途退出 → 进入 `unconfirmable_pids`，
   其余 PID 照常采样、照常出报告。
4. 巡检在线程池中执行，不阻塞事件循环，**巡检期间服务照常接入**（见并发测试）。

## 目录结构

```
app/                 巡检 API（FastAPI）
  inspector.py       /proc 解析与两轮采样核心逻辑（可注入 proc_root 便于测试）
  main.py            HTTP 端点 + 演示场景编排
sample/              本地样例：可复现 CLOSE_WAIT 的场景服务 + 端口预留样例
  sample_app.py      场景控制（拉起/释放 holder 进程）+ 端口预留 API
  holder.py          持有连接的样例进程（fork 共享 / 等待信号退出）
  closer.py          接受连接后立即关闭，使对端进入 CLOSE_WAIT
  port_reservations.py  端口预留注册表、交接启动、到期清理
  tcp_sample.py      接手预留端口的 TCP 样例（服务一条连接后退出）
tests/               49 项测试：假 procfs 单测、API 测试、真实 /proc、真实服务 e2e
docker-compose.yml   两容器编排（api 共享 sample 的 PID 命名空间）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
```

- 巡检 API：http://localhost:8000 ，交互式文档：http://localhost:8000/docs
- 样例场景服务：http://localhost:8001 ，交互式文档：http://localhost:8001/docs

> 关键配置：compose 中 `api` 服务使用 `pid: service:sample` 与 sample 共享 PID
> 命名空间，否则跨容器看不到 holder 进程的 `/proc/<pid>`。
>
> 端口预留：`sample` 服务额外映射了 `20200-20299` 供调试客户端从宿主机连接
> 样例。预留/启动 API 本身只保证端口在 **sample 容器内**被占住；要让本机
> 调试脚本连上样例，请选择该段内的端口。

## 在样例服务的 /docs 操作端口预留与启动

调试脚本的流程是「先拿到端口 → 再配置客户端 → 启动 TCP 样例」。
对应的三个步骤都在 **http://localhost:8001/docs** 的 `ports` 分组里：

1. `POST /ports/reservations` 预留端口。请求体：

   ```json
   { "port": 20200, "ttl_seconds": 30, "bind_address": "0.0.0.0" }
   ```

   服务在 sample 容器内 bind 该 IPv4 TCP 端口（**只 bind、不 listen**），
   返回 `reservation_id` 和 `expires_at`。端口已被外部进程占用，或已有有效
   预留时返回 **409** `port_conflict`。

2. 用拿到的端口配置调试客户端。

3. `POST /ports/reservations/{reservation_id}/launch` 启动样例子进程。
   父进程把预留 socket 通过 `pass_fds` 交给子进程，由子进程 `listen`，
   端口占用全程不断档。子进程 `listen` 成功后通过管道写入就绪确认；
   服务只在**预留到期前**校验通过后才返回 `state=active`。
   同一编号至多启动一次（重复启动 409）。

样例行为：只服务**一条**连接，向客户端发送预留编号（一行文本），
等客户端断开后退出并释放端口。

失败语义（均在返回前完成清理，返回时端口已可重新 bind）：

| 情况 | HTTP | `detail.code` | 结果 |
| --- | --- | --- | --- |
| 端口已被占用 / 已有预留 | 409 | `port_conflict` | 不产生预留 |
| 到期仍未确认接手 | 504 | `launch_timeout` | 编号 `expired`，子进程被回收，端口释放 |
| 子进程提前退出 / 就绪消息不匹配 | 502 | `launch_failed` | 编号 `failed`，子进程被回收，端口释放 |
| 编号已过期/已作废再启动 | 410 | `reservation_expired` | 不启动 |
| 同一编号重复启动 | 409 | `reservation_state_conflict` | 不启动 |

迟到的就绪消息不会让旧编号复活：交接只在 `launching` 且未过期、未开始清理时
被接受，终态记录一律拒绝。过期/失败/取消后端口可立即重新预留，
新编号与旧编号互不影响。

辅助端点：`GET /ports/reservations`、`GET /ports/reservations/{id}`、
`DELETE /ports/reservations/{id}`（作废并释放端口）。

## 在 /docs 试跑两个场景

### 场景一：共享连接进入 CLOSE_WAIT

`POST /demo/run-shared-close-wait`，请求体：

```json
{ "interval_seconds": 1, "children": 2 }
```

holder 父进程建连后 fork 出 2 个子进程，父子共 3 个 PID 持有**同一个 socket
（同一 inode）**；closer 主动断开后该连接在所有 holder 上进入 CLOSE_WAIT。
返回中该连接只出现一次，`holders_round2` 列出全部 3 个 PID 及各自 FD。

### 场景二：巡检中进程退出

`POST /demo/run-exit-during-inspection`，请求体：

```json
{ "interval_seconds": 2 }
```

服务在两轮采样间隔过半时通知 holder 退出；第二轮采样发现进程消失，该 PID 进入
`unconfirmable_pids`（含原因与第一轮身份信息），`rounds[1].failed_pids` 同步记录。

### 直接巡检任意 PID

`POST /api/v1/inspect`：

```json
{ "pids": [1234, 5678], "interval_seconds": 2 }
```

返回结构：

```json
{
  "pids": [1234, 5678],
  "interval_seconds": 2.0,
  "rounds": [ {"round": 1, "sampled_pids": [...], "failed_pids": [...], "...": "..." } ],
  "close_wait_connections": [
    {
      "connection": {"local": "10.0.0.2:40000", "remote": "10.0.0.1:9000",
                     "state": "CLOSE_WAIT", "inode": 89665175},
      "round1_inode": 89665175,
      "round2_inode": 89665175,
      "inode_stable": true,
      "holders_round2": [ {"pid": 1234, "comm": "holder", "fds": [3]} ]
    }
  ],
  "unconfirmable_pids": [
    {"pid": 5678, "reason": "process exited between the two rounds",
     "round1": {"pid": 5678, "comm": "python", "starttime": 1365, "error": null},
     "round2": null}
  ]
}
```

清理演示进程：`DELETE /demo/cleanup`。

## 不用 Docker 的本地运行方式

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
# 终端 1：样例场景服务（同时提供 /ports/reservations 预留/启动 API）
SAMPLE_STATE_DIR=/tmp/sample-state \
  python -m uvicorn sample_app:app --app-dir sample --port 8001
# 终端 2：巡检 API（同机即同 PID 命名空间，无需 pid 共享）
SAMPLE_BASE_URL=http://127.0.0.1:8001 \
  python -m uvicorn app.main:app --port 8000
```

> 样例服务进程与预留 socket 必须在**同一个容器的网络命名空间**里：
> 预留时在当前进程 bind 的 socket 通过 `pass_fds` 直接交给样例子进程，
> 因此样例不需要重新 bind，也不存在"父进程先释放、子进程再抢"的窗口。
> 这也意味着预留的端口在 sample 容器内部可见，若要让宿主机客户端连接，
> compose 需要把该端口映射出来（见下文 compose 的 `ports` 说明）。

## 测试

```bash
pip install -r requirements.txt pytest
pytest                      # 全部 49 项（含真实进程 e2e，约 20s）
pytest -m "not live"        # 跳过需要拉起 uvicorn 的 e2e
pytest tests/test_port_reservations.py tests/test_live_ports_e2e.py
```

## 边界与限制

- 仅采集 **IPv4**（`/proc/<pid>/net/tcp`）；IPv6 的 `tcp6` 不在范围内。
- 连接身份按四元组匹配，并额外比对两轮 socket inode（`inode_stable`）。
- 受查 PID 不属于当前用户且无权读其 `/proc/<pid>/fd` 时，该 PID 计入
  `unconfirmable_pids`，不影响其他 PID；容器内默认以 root 运行可规避。
- 采样间隔内恰好完成关闭并被新连接复用四元组的极端情况，靠两轮 inode 比对兜底识别。
- 端口预留同样只针对 **IPv4 TCP**；`bind_address` 仅接受 IPv4 字面量。
- 预留期间的检测依赖内核 bind 冲突：外部进程若是「带 `SO_REUSEADDR`、只 bind
  未 listen」的 socket，内核允许两者共存（Linux 语义），此时无法在 bind 阶段
  发现争用；正常 listen 的服务不受影响。
- 样例约定只服务一条连接；若客户端一直不断开，样例会在 `--hold-seconds`
  （默认 300s）或接受连接超时后自行退出，端口随之释放。
