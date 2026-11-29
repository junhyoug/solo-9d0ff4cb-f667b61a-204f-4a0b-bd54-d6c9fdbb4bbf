# 压缩进程运维页（Flask + Docker Compose）

日志压缩进程“卡顿但没死”时，直接重启会毁掉现场。本服务运行一个样例压缩子进程，定时探测它；探测超时后**一边限时取线程栈、一边继续探测**，采集结束或到时再做处置：新探测确认恢复就保留原进程，否则重启。迟到的线程栈只归档到原进程，旧探测永远不能处置新出现的进程。

## 快速启动

```bash
docker compose up --build       # 打开 http://localhost:8000
```

本地不用容器也可以：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python app.py                   # http://127.0.0.1:8000
```

页面顶部三个操作：

| 操作 | 作用 |
| --- | --- |
| 让样例失去响应 / 恢复响应 | 切换样例 `/ping` 的响应状态；失联期间压缩线程仍在跑 |
| 取栈回报延迟 + 应用延迟 | 取栈完成后人为推迟回报，用来演练“到时未回报”和“迟到线程栈” |

页面每秒刷新，显示样例进程号、当前阶段、最近探测、每个事件的处置结论、采集期间的探测序列，以及实际取得的线程栈（含采集/回报时间、PID、代数、是否迟到）。

## 工作流程

1. **定时探测**：每 `PROBE_INTERVAL_MS` 请求样例 `/ping`，超时 `PROBE_TIMEOUT_MS`，并校验返回的 PID，避免把别的进程当成目标。
2. **探测超时 → 开启事件（episode）**：为原 PID 记录一次事件，同时启动两个线程：
   - *取栈线程*：执行 `py-spy dump --pid <pid>`，整体受 `COLLECTION_TIMEOUT_MS` 限制；到时用 `killpg(SIGKILL)` 终止采集进程组，记录“取栈超时”。
   - *探测线程*：每 `INCIDENT_PROBE_INTERVAL_MS` 继续探测同一个 PID，探测结果只归入本事件。
3. **判定**：采集回报、或到达时限时关闭判定窗口。取“采集窗口内”开始的最新一次新探测：
   - 成功 → **保留原进程**，不重启；
   - 未成功/没有有效探测 → **重启**：先递增进程代数使所有在途探测/栈失效，再终止旧进程、启动新进程并等待就绪。
4. **隔离**：
   - 每个 `WorkerInstance` 带单调递增的 `generation`；提交任何结果前校验 `(instance, generation)`，旧探测不能作用于新进程。
   - 事件与 PID/代数绑定；迟到的线程栈追加到原事件并标 `late: true`，不改变已作出的处置。
   - 重启先把代数加一、把 `self._instance` 置空，再做耗时的终止/启动，避免竞态窗口。
   - 时到后**开始**的探测不算采集窗口证据（它证明不了采集期间已恢复）。
5. **退避**：每轮事件后等待 `RESTART_COOLDOWN_MS`；同一进程在取栈期间不会重复开事件（监管循环被事件阻塞）。监管循环检查到自身结果属于旧代数时会等待一个探测间隔，避免连续失败时忙转。

## 关键配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `WORKER_PORT` | 18080 | 样例进程监听端口（仅 127.0.0.1） |
| `PROBE_TIMEOUT_MS` | 1200 | 单次探测超时 |
| `PROBE_INTERVAL_MS` | 2000 | 正常探测间隔 |
| `INCIDENT_PROBE_INTERVAL_MS` | 500 | 取栈期间探测间隔 |
| `COLLECTION_TIMEOUT_MS` | 6000 | 取栈时限，也是判定窗口 |
| `RESTART_COOLDOWN_MS` | 1000 | 处置后的冷却 |
| `REPORT_DELAY_MS` | 0 | 启动时的默认取栈回报延迟（页面上可改，只作用于新事件） |
| `PY_SPY_BIN` | 空 | py-spy 路径；为空时用 `PATH` 里的 `py-spy` |
| `DUMP_CMD` | 空 | 测试/特殊环境用：替换取栈命令，支持 `{pid}` 占位符 |
| `PORT` | 8000 | Flask 监听端口 |

## 实现要点

- `sample_worker.py`：`ThreadingHTTPServer`，3 个压缩线程持续做 zlib 压缩；`/ping` 在“失联”模式下阻塞，`/admin/*` 始终可用。启动时调用 `prctl(PR_SET_PTRACER_ANY)`，让同 uid 的 py-spy 能穿透 `yama/ptrace_scope=1`。
- `ops_controller.py`：监管线程 + 事件线程 + 取栈线程。状态都用锁保护；取栈用独立进程组，超时整组杀掉；回报延迟取自事件开始时的快照。
- `app.py`：单进程 Flask（gunicorn 1 worker + 8 threads）。监管状态是进程内内存态，**不能多 worker**，否则每个 worker 都会拉起并监管自己的样例进程。进程退出时通过 `atexit` 走一遍 `controller.stop()`。
- 样例进程的 stdin 由父进程持有，父进程退出（含 SIGKILL）时样例读到 EOF 自行退出；不用 `PR_SET_PDEATHSIG`，因为父进程是多线程的，内核按 fork 线程计，请求线程结束会误杀健康子进程（实测踩到过）。
- 监管在页面首次请求时惰性启动（`before_request`），因此“页面打开到首次探测”的间隔取决于第一个请求的时间；进程本身从 `controller.start()` 到就绪实测约 0.1s。

## 实测

环境说明：本机没有 Docker CLI，也没有可用的容器运行时，因此**未实际执行 `docker compose up`**；Compose 文件只做了 YAML 解析校验。功能实测是在本机 Python 3.11.2 虚拟环境里用 `gunicorn 27.0.1`（与镜像 CMD 相同参数）和真实 `py-spy 0.4.4` 完成的。依赖版本已在 `requirements.txt` 锁定。

### 单元测试

```bash
python -I -m unittest discover -s tests -p 'test_*.py' -v   # 12 passed
```

覆盖：恢复则保留、最新探测失败则重启、到时后开始的探测不算证据、旧事件不能处置新进程、重启竞态、探测窗口过滤、延迟参数边界、采集进程组被杀、`{pid}` 替换与环境变量解析。

### 端到端实测

```bash
# 终端 1（慢采集包装器便于卡住取栈）
echo 0 > /tmp/dump_delay.txt
PORT=8101 WORKER_PORT=18101 COLLECTION_TIMEOUT_MS=3000 PROBE_TIMEOUT_MS=600 \
PROBE_INTERVAL_MS=700 INCIDENT_PROBE_INTERVAL_MS=200 RESTART_COOLDOWN_MS=300 \
PY_SPY_BIN=/path/to/py-spy \
DUMP_CMD="python -I tests/slow_dump.py --pid {pid} --delay-file /tmp/dump_delay.txt --py-spy /path/to/py-spy" \
python app.py

# 终端 2
python -I tests/e2e_check.py --base http://127.0.0.1:8101     # 全部检查通过
```

`tests/slow_dump.py` 先睡 `delay-file` 里的秒数，再 `exec` 真 py-spy，所以除“卡住”场景外取得的都是真实线程栈。

结果（5 个场景，全部 PASS）：

| 场景 | 条件 | 结果 |
| --- | --- | --- |
| A | 探测超时；取栈 0.06s 成功；期间一直无响应 | 取栈时限内完成；未确认恢复 → 重启，PID 2158 → 2252，取得 7 个线程的真实栈 |
| B | 取栈耗时 1.2s；期间恢复响应 | 采集窗口内新探测成功 → 保留，PID 不变；栈为原进程、`late=false` |
| C | **取栈超时**：采集挂起 30s，时限 3s | 3.1s 关闭判定（未等采集）；标记 `timed_out`；记录“取栈超时：3.00s 内未完成，已终止采集进程”；期间探测 4 次；→ 重启 |
| D | **取栈回报延迟 5s**（采集很快，回报晚于 3s 时限） | 按时限关闭 → 重启；5s 后迟到栈仍归档，`late=true`、PID/代数属原进程；处置结果不变；新 PID 名下无旧栈 |
| E | 持续无响应，取栈期间 | 不为同一 PID 重复开事件；只处置一次，旧 PID 仅一条记录 |

另有一次受控计时实测（B 的加强版）：触发后 +1.04s 恢复，+0.80s 的探测成功、+1.24s 的探测成功，栈 +1.26s 回报 → `kept`，保留 PID 3197。

### 清理验证

给 gunicorn master 发 SIGTERM 后，样例子进程 200ms 内自行退出，无残留端口/进程。

## 余项与已知限制

- **未在容器内实跑**：本机无 Docker，镜像构建与 Compose 启动未验证；`Dockerfile` 未安装额外 apt 包以外的东西，但 `py-spy` 能否在容器内 attach 取决于运行时的 seccomp/yama 配置。若被拒，可在 Compose 里加 `cap_add: [SYS_PTRACE]`（文件里已有注释）。
- **py-spy 阻塞式 dump 有固有停顿**：`py-spy dump` 会短暂暂停目标进程，这是取栈本身的开销；页面只控制“取栈”和“回报”的时序，不改变 py-spy 行为。
- **延迟只对新事件生效**：修改回报延迟不会移动已开始事件的回报时间（刻意如此，避免操作中途改变判定窗口）。
- **单实例内存态**：重启本服务会丢失历史事件与代数计数；多副本部署需要额外的分布式协调，当前明确只支持单实例。
- **判定窗口的语义**：只有在采集窗口**内开始**的探测才算“新探测”；到时后才开始的探测不算。这是为避免“采集已经超时后又过很久才恢复”被误判为“采集期间恢复”。若希望更宽松，可调整 `_fresh_probes(include_after_deadline=...)`。
- **样例进程只监听 127.0.0.1**，页面操作通过本机回环转发；如改成远程样例，需要单独加鉴权，当前没有任何鉴权。
- 事件记录最多保留 `max_episodes=20` 条（内存）；线程栈文本会完整保留，长栈可能让 `/api/status` 变大。
