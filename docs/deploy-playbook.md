# STT-Hub 部署手册（可复制）

四件东西：**NAS 服务端（Rust）**、**GPU worker（Windows，默认 Desktop+Tray）**、
**CPU worker（Mac，可选）**、**客户端**。
本手册只写「怎么从零装出一套能跑的系统」，不写历史；决策依据在 `docs/evidence/m1/`。

```
客户端 PlugScribe ──HTTP──▶ NAS 服务端 :8188 ──NATS :4222──▶ worker（Windows 服务）
                                    ▲                                │
                                    └──────────── 结果回传 ───────────┘
```

Mac CPU worker 走独立的 `stt-worker-cpu` / `stt.tasks.cpu` lane，不改变上面的默认
GPU 路径；配置见「二之二」。

---

## 一、NAS 服务端（Rust）

### 1.1 前置

- NAS 上有 Docker 与 Compose v2（`docker compose version` 可用）
- 只有一个部署根 `/volume1/docker/stt-hub/`；NATS 由本项目的 compose 管理，
  不再假设“机器上已经有一个 NATS 容器”或旧网络
- 需要一个存 token 的 `server.env`；**不要把 token 写进 compose**

### 1.2 目录布局

```
/volume1/docker/stt-hub/
├── compose.yaml                 # 唯一部署入口
├── .env                         # Tailscale 地址、可选镜像覆盖
├── server.env                   # 运行时环境变量 + token（0600，不提交）
├── data-prod/                   # jobs.db + storage/（挂到容器 /data-prod）
├── nats/                        # JetStream FileStore（挂到容器 /data）
├── backups/                     # jobs.db/server.env/nats 快照
└── src/                         # 仓库 checkout（构建上下文，运行时不挂载）
```

构建不要在 NAS 上现编译。先在能访问 Docker 的开发机执行：

```bash
scripts/build_rust_server.sh              # 默认 linux/amd64
# 输出 dist/rust-server/stt-hub-server-linux-amd64
```

把仓库与制品同步到 NAS 后，用预编译 Dockerfile 构建：

```bash
cd /volume1/docker/stt-hub/src
docker build -f deploy/rust-server/Dockerfile.prebuilt -t stt-hub-server:0.2.1 .
```

### 1.3 `server.env` 必填项

```dotenv
STT_RUST_STORE=sqlite
STT_RUST_DB=/data-prod/jobs.db
STT_RUST_STORAGE=/data-prod/storage
STT_RUST_NATS_URL=nats://stt-hub-nats:4222
STT_RUST_NATS_STREAM=STT_TASKS
STT_RUST_NATS_CONSUMER=stt-worker
STT_RUST_NATS_SUBJECT=stt.tasks.command
STT_RUST_NATS_CPU_CONSUMER=stt-worker-cpu
STT_RUST_NATS_CPU_SUBJECT=stt.tasks.cpu
STT_RUST_TOKEN_SECOND=<第二租户 token>
STT_RUST_BYPASS_CLIENTS=<逗号分隔的 bypass client id>
# 多 Worker 身份：JSON 最稳，token 可含逗号/冒号
STT_RUST_WORKERS={"w1":"<4070 token>","mac-cpu":"<mac token>"}
# 兼容旧配置：只配单 token 时绑定到 STT_RUST_WORKER_ID（缺省 w1）
# STT_RUST_WORKER_TOKEN=<worker token>
STT_RUST_GRANT_KEY_FILE=/run/secrets/grant_key      # 或 STT_RUST_GRANT_KEY
# 可选
STT_RUST_INLINE_RESULT_MAX_BYTES=1048576            # 内联结果上限
STT_RUST_STORAGE_HIGH_WATER_BYTES=0                 # 0=不限
STT_RUST_SPEECH_SYNC_WAIT_SECONDS=30                # /v1/speech_to_text 有界等待
STT_HUB_INPUT_RETENTION_DAYS=7                      # 终态源音频保留窗
STT_HUB_RESULT_RETENTION_DAYS=30                    # 终态结果制品保留窗
STT_HUB_CLEANUP_INTERVAL_SECONDS=900                # 回收任务间隔
# STT_HUB_RESULT_ARCHIVE_ENABLED=1                  # 仅当结果已归档到 Garage 后开启
STT_RUST_ADMIN=1                                    # 仅测试用
STT_RUST_SIMULATED_WORKER=1                          # 仅测试用（无 GPU 时）
```

保留策略只在显式配置 `STT_HUB_INPUT_RETENTION_DAYS` 或
`STT_HUB_RESULT_RETENTION_DAYS` 时启用；两个都不配就不启动回收任务，避免本地
契约套件或临时调试误删 fixture。生产 compose 两个都配。回收只处理
`completed` / `failed` / `cancelled`，DB 行保留；结果目录删除后
`/result` 与 `/artifact/*` 返回 404。`/metrics` 里的
`stt_hub_cleanup_*` 是真实计数，不再恒为 0。

**结果在归档到 Garage 之前仍是唯一权威副本**，所以 `result retention` 默认
只统计、不删除；只有 `STT_HUB_RESULT_ARCHIVE_ENABLED=1`（WI-146 完成对象写入
与历史 backfill 后）才允许清理本地结果目录。input retention 不受此开关影响。
保留天数 `0` 或非法值回落到默认值（7/30），不会被解释成“立即全删”；
上限 3650 天。间隔下限 60 秒。

### 1.4 启动与切流

首次把旧双目录迁到单一根目录，按 §1.7 做一次性迁移。迁移完成后，日常部署只有：

```bash
cd /volume1/docker/stt-hub
cp <repo>/deploy/rust-server/compose.yaml .
cp <repo>/deploy/rust-server/compose.env.example .env
# 编辑 .env：填 NAS 的 Tailscale 地址；server.env 放 token 与运行配置
docker compose config >/dev/null          # 只渲染，不启动
sudo bash <repo>/deploy/rust-server/preflight.sh
docker compose up -d
docker compose ps
```

`docker compose config` 失败就不要继续；它能在不碰生产的情况下发现端口、镜像、
必填变量和 bind 路径问题。`preflight.sh` 只读检查数据目录、属主、镜像与端口，
不打印 token。

镜像升级：

```bash
cd /volume1/docker/stt-hub
STT_HUB_SERVER_IMAGE=stt-hub-server:0.2.1 docker compose up -d
```

Compose 会重建 server 容器；`data-prod/` 与 `nats/` 都是 bind mount，数据不动。
切流前仍建议先备份 `data-prod/jobs.db` 与 `server.env`。

### 1.5 验收

```bash
curl -s localhost:8188/healthz            # 200
curl -s localhost:8188/metrics | head     # 有 http_requests_total / jobs_by_status /
                                          # stt_hub_dispatcher_events_total / storage_bytes
docker compose -f /volume1/docker/stt-hub/compose.yaml logs server | grep -E 'stream|consumer|advisory'
# 期望：
#   dispatch: stream STT_TASKS 已存在且参数一致
#   dispatch: consumer stt-worker 已存在且参数一致
#   dispatch: consumer stt-worker-cpu 已存在且参数一致
#   dispatch: 已订阅投递耗尽 advisory: $JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.STT_TASKS.stt-worker
#   dispatch: 已订阅投递耗尽 advisory: $JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.STT_TASKS.stt-worker-cpu
```

契约套件（需要三个 token 文件）：

```bash
python conformance/check.py --base-url http://<nas>:8188 \
  --token-file <primary> --token2-file <second> --disabled-token-file <disabled> \
  --allow-mutate --skip-liveness
# 期望：188 通过 / 0 失败 / 0 跳过
```

### 1.6 回滚

```bash
cd /volume1/docker/stt-hub

# 回滚镜像：shell 变量优先于 .env 里的 STT_HUB_SERVER_IMAGE
STT_HUB_SERVER_IMAGE=stt-hub-server:0.2.0 docker compose up -d

# 数据回滚：先停 server，换回 backups/ 里的 jobs.db，再起
docker compose stop server
cp backups/<timestamp>/jobs.db data-prod/jobs.db
docker compose up -d server
```

旧 Python Server 已退役，不再保留“切回 Python 容器”的回退路径；Python 只在
历史证据里存在。

### 1.7 从旧双目录一次性迁移

旧状态是 `/volume1/docker/stt-hub/` 只放 NATS 数据、`/volume1/docker/stt-hub-rs/`
放 Rust Server，容器由 `docker run` 启动。迁移后只保留
`/volume1/docker/stt-hub/`，容器名统一为 `stt-hub-server` 与 `stt-hub-nats`。

```bash
cd /volume1/docker
ts=$(date +%Y%m%dT%H%M%S)

# 1) 备份到独立目录；验证通过前不要删
mkdir -p stt-hub-migration-$ts
cp stt-hub-rs/data-prod/jobs.db stt-hub-migration-$ts/
cp stt-hub-rs/server.env stt-hub-migration-$ts/
tar czf stt-hub-migration-$ts/nats.tgz -C stt-hub nats
tar czf stt-hub-migration-$ts/old-deploy-root.tgz -C /volume1/docker stt-hub-rs

# 2) 停服务（先 server 后 broker）
docker stop stt-hub-rs stt-hub-nats

# 3) 搬到单一根目录；同一文件系统内是 rename，属主不变
mv stt-hub-rs/data-prod stt-hub/data-prod
mv stt-hub-rs/server.env stt-hub/server.env
mv stt-hub-rs/src stt-hub/src
mv stt-hub-rs/backups stt-hub/backups

# 4) 删旧容器（数据已在宿主机 bind mount 上）
docker rm stt-hub-rs stt-hub-nats

# 5) 放 compose 与 .env，校验后启动
cp <repo>/deploy/rust-server/compose.yaml stt-hub/compose.yaml
cp <repo>/deploy/rust-server/compose.env.example stt-hub/.env
# 编辑 stt-hub/.env，填 NAS 的 Tailscale 地址
cd stt-hub && docker compose config >/dev/null && docker compose up -d

# 6) 验收：healthz、两个容器 healthy、真实任务 completed
```

观察至少一个真实任务 completed、`num_redelivered=0` 后，再删除
`/volume1/docker/stt-hub-rs/` 与 `stt-hub-migration-$ts/`。

```bash
# 仅在验收通过后
rm -rf /volume1/docker/stt-hub-rs /volume1/docker/stt-hub-migration-$ts
```

注意：

- 不要 `docker compose down -v`；本项目不用命名卷，但这条命令没有收益。
- `stt-hub_default` 网络由 compose 项目 `stt-hub` 复用，不需要重建。
- NATS 数据 608K、server 数据 45M，迁移窗口以“停容器 + rename + 起容器”计，
  通常几十秒，不涉及跨盘拷贝。

---

## 二、GPU worker（Windows，Desktop+Tray；Service 可选）

当前 <dev-pc> 生产形态是 **Desktop + Tray**：登录后由 Startup/计划任务拉起 Worker、
Gate 与托盘，托盘负责 pause/resume/stop 与状态颜色。Service 形态仍保留，适合
无头机器或明确要求开机即跑的部署；两种形态共用同一套 venv、`worker.env` 与
模型缓存。下面的 WinSW 步骤是 **Service 可选路径**，不是唯一安装方式。

### 2.1 前置

| 项 | 要求 |
|---|---|
| 系统 | Windows 10/11 + NVIDIA 驱动（支持 CUDA 12.4） |
| GPU | 显存 ≥ 8 GB（large-v3 fp16 + 对齐 + 分离约 6.6 GB） |
| Python | **3.11.x**（3.13 无 torch 2.6 / pyannote 4.0.4 轮子） |
| 网络 | 能到 NAS 的 `8188`（API）与 `4222`（NATS，通常走 tailnet） |
| ffmpeg | 必须在 PATH 中，且**服务里要显式加**（见 2.5 坑 1） |
| 磁盘 | 模型缓存约 7.7 GB |

### 2.2 装 venv 与依赖

```powershell
py -3.11 -m venv C:\Users\<user>\stt-win

# torch 必须用 CUDA 轮子，且装完不能再让 pip 动它
& C:\Users\<user>\stt-win\Scripts\pip.exe install torch==2.6.0+cu124 torchaudio==2.6.0+cu124 `
  --index-url https://download.pytorch.org/whl/cu124
& C:\Users\<user>\stt-win\Scripts\pip.exe install torchvision==0.21.0+cu124 `
  --index-url https://download.pytorch.org/whl/cu124

# whisperx 与锁版依赖（版本必须与 deploy/worker/requirements-whisperx-lock.txt 一致）
& C:\Users\<user>\stt-win\Scripts\pip.exe install `
  whisperx==3.8.5 ctranslate2==4.7.1 pyannote-audio==4.0.4 `
  transformers==4.57.6 tokenizers==0.22.2 safetensors==0.7.0 av==17.0.1 numpy==2.4.3 nltk==3.9.4
```

验证：

```powershell
& C:\Users\<user>\stt-win\Scripts\python.exe -c "import torch,whisperx,torchvision;print(torch.__version__, torch.cuda.is_available(), torchvision.__version__)"
# 期望：2.6.0+cu124 True 0.21.0+cu124
```

### 2.3 模型缓存

从已有环境复制时**必须保留文件内容**（HF 缓存里 `snapshots/` 是指向 `blobs/` 的软链接）：

```bash
# WSL 侧：-h 解引用，否则 Windows 建软链接失败
tar -chf /mnt/c/Users/<user>/hf-cache.tar -C ~/.cache huggingface
```

```powershell
tar.exe -xf C:\Users\<user>\hf-cache.tar -C C:\Users\<user>\hf-cache
# 解压后实际层级是 C:\Users\<user>\hf-cache\huggingface\hub
```

对应环境变量（**两个都要设对**）：

```dotenv
HF_HOME=C:\Users\<user>\hf-cache\huggingface
STT_HUB_WHISPERX_CACHE_DIR=C:\Users\<user>\hf-cache\huggingface\hub
HF_HUB_OFFLINE=1
```

### 2.4 worker 环境变量

`C:\Users\<user>\win-worker.env`（`KEY=VALUE` 一行一个）：

```dotenv
STT_HUB_SERVER_URL=http://<nas>:8188
STT_HUB_NATS_URL=nats://<nas>:4222
STT_HUB_NATS_STREAM=STT_TASKS
STT_HUB_NATS_CONSUMER=stt-worker
STT_HUB_NATS_SUBJECT=stt.tasks.command
STT_HUB_WORKER_ID=w1
STT_HUB_WORKER_TOKEN=<worker token>
STT_HUB_WORKER_INCARNATION=inc_<时间戳>
STT_HUB_WORKER_HEARTBEAT=C:\Users\<user>\worker-heartbeat.json
STT_HUB_WORKER_HEARTBEAT_INTERVAL_SECONDS=10
STT_HUB_WORKER_BACKEND=whisperx
STT_HUB_WORKER_MODELS=whisperx-large-v3
STT_HUB_WHISPERX_DEVICE=cuda
STT_HUB_WHISPERX_COMPUTE_TYPE=float16
STT_HUB_WHISPERX_ALIGNMENT_MODELS=zh=jonatasgrosman/wav2vec2-large-xlsr-53-chinese-zh-cn
STT_HUB_WHISPERX_DIARIZATION_MODEL=pyannote/speaker-diarization-community-1
STT_HUB_WHISPERX_LOCAL_FILES_ONLY=true
HF_HOME=C:\Users\<user>\hf-cache\huggingface
STT_HUB_WHISPERX_CACHE_DIR=C:\Users\<user>\hf-cache\huggingface\hub
HF_HUB_OFFLINE=1
TRANSFORMERS_OFFLINE=1
```

这是默认 GPU lane。Worker 身份 `w1` 与 token 必须出现在 Server 的
`STT_RUST_WORKERS` 里；Server 不再只接受一个全局 worker token。

### 2.5 注册成 Windows 服务（WinSW）

目录 `C:\Users\<user>\winsw\`：

**`run-worker.cmd`**

```bat
@echo off
set "PATH=C:\Program Files\ffmpeg\bin;%PATH%"
for /f "usebackq tokens=1,* delims==" %%a in ("C:\Users\<user>\win-worker.env") do set "%%a=%%b"
set "PYTHONUNBUFFERED=1"
set "PYTHONPATH=D:\Repos\stt-hub\src"
cd /d "D:\Repos\stt-hub"
"C:\Users\<user>\stt-win\Scripts\python.exe" -m stt_hub.worker.run >> "C:\Users\<user>\win-service.log" 2>&1
```

**`stt-hub-worker.xml`**

```xml
<service>
  <id>stt-hub-worker</id>
  <name>STT-Hub Worker (Windows native)</name>
  <description>STT-Hub GPU worker: consumes JetStream commands from the NAS Rust server.</description>
  <executable>C:\Windows\System32\cmd.exe</executable>
  <arguments>/c "C:\Users\<user>\winsw\run-worker.cmd"</arguments>
  <workingdirectory>D:\Repos\stt-hub</workingdirectory>
  <logpath>C:\Users\<user>\winsw\logs</logpath>
  <log mode="roll-by-size"><sizeThreshold>10240</sizeThreshold><keepFiles>4</keepFiles></log>
  <onfailure action="restart" delay="10 sec"/>
  <resetfailure>1 hour</resetfailure>
  <stoptimeout>30 sec</stoptimeout>
</service>
```

安装（该 exe 与 xml 必须同名）：

```powershell
Copy-Item WinSW-x64.exe stt-hub-worker.exe
.\stt-hub-worker.exe install
.\stt-hub-worker.exe start
sc.exe query stt-hub-worker     # STATE: 4 RUNNING
```

### 2.6 验收

```powershell
# 1) 心跳（10 秒一次）
Get-Content C:\Users\<user>\worker-heartbeat.json

# 2) 日志里应有 whisperx.loaded / worker.started，然后每隔 10 秒一次 worker/status 200
Get-Content C:\Users\<user>\win-service.log -Tail 20

# 3) 端到端：上传一段音频，带 diarize=true，等 completed，看 SPEAKER_xx
```

热态参考数字（60 秒中文 + 分离，4070）：**9 秒**；服务刚启动首次任务含模型加载约 166 秒。

### 2.7 回滚到 WSL（若旧环境保留）

```bash
wsl -d Ubuntu -u root systemctl enable --now stt-hub-worker
schtasks /change /tn "STT-Hub Worker Supervisor" /enable
C:\Users\<user>\winsw\stt-hub-worker.exe stop
```

---

## 二之二、CPU worker（Mac，可选）

第一档多 Worker 里，Mac 走独立 CPU lane，不是“Windows 关机后的备胎”：

```dotenv
STT_HUB_WORKER_BACKEND=whisperx
STT_HUB_WORKER_ID=mac-cpu
STT_HUB_WORKER_TOKEN=<mac token>
STT_HUB_SERVER_URL=http://<nas>:8188
STT_HUB_NATS_URL=nats://<nas>:4222
STT_HUB_NATS_STREAM=STT_TASKS
STT_HUB_NATS_CONSUMER=stt-worker-cpu
STT_HUB_NATS_SUBJECT=stt.tasks.cpu
STT_HUB_WORKER_MODELS=whisperx-large-v3
STT_HUB_WORKER_IDLE_EXIT_SECONDS=0
STT_HUB_WHISPERX_ASR_MODEL=large-v3
STT_HUB_WHISPERX_DEVICE=cpu
STT_HUB_WHISPERX_COMPUTE_TYPE=int8
STT_HUB_WHISPERX_LANGUAGE=zh
STT_HUB_WHISPERX_ALIGNMENT_MODELS=zh=jonatasgrosman/wav2vec2-large-xlsr-53-chinese-zh-cn
STT_HUB_WHISPERX_DIARIZATION_ENABLED=true
STT_HUB_WHISPERX_DIARIZATION_MODEL=pyannote/speaker-diarization-community-1
STT_HUB_WHISPERX_LOCAL_FILES_ONLY=true
```

Mac 依赖 `deploy/worker/requirements-whisperx-macos-arm64.txt` 的 pin 组合，
并用 `HF_HOME` 指向已有模型缓存；没有 HF token 时，pyannote 会从本地缓存加载。
ASR 在 macOS 走 CPU（ctranslate2 没有 MPS/Core ML 后端），不是 GPU/ANE 加速；
MLX backend 是单独调查，不在本手册的已验收范围。

### 安装为 LaunchAgent（推荐）

`deploy/macos/install.sh` 把上面的配置写进 `worker.env`（mode 600），并安装两个
用户级 LaunchAgent：Worker 登录自启、崩溃后重启；Tray 登录自启，但 “Quit UI”
后不会自己回来。plist 只带 `STT_HUB_ENV_FILE` 路径，不放 token。

```bash
cd /path/to/stt-hub
STT_HUB_WORKER_TOKEN="$(rbw get <entry>)" \
  ./deploy/macos/install.sh \
  --server-url http://<nas>:8188 \
  --nats-url nats://<nas>:4222
```

已存在 `worker.env` 时脚本保留原配置，只重渲染 plist 并重启 agent。卸载：

```bash
./deploy/macos/uninstall.sh          # 删 agent、托盘 app、token 与 state，保留 venv/logs
./deploy/macos/uninstall.sh --purge  # 再删安装目录；HF 模型缓存始终保留
```

控制语义与 Windows Tray 相同：

```bash
PY=~/stt-hub-mac-worker/venv/bin/python
STATE=~/.local/state/stt-hub/mac-cpu.json
$PY -m stt_hub.worker.tray "$STATE" status   # 或 pause / resume / stop
```

菜单栏图标颜色与右键菜单中的 “Worker: <state>” 由同一个状态投影驱动；
`Quit UI` 只关 UI，Worker 继续接单。详细路径和排障见
`deploy/macos/README.md`。

提交到 CPU lane：

```bash
curl -sS -X POST http://<nas>:8188/v1/transcriptions \
  -H 'Authorization: Bearer <client-token>' \
  -F 'file=@sample.wav' \
  -F 'model=whisperx-large-v3' \
  -F 'lane=cpu' \
  -F 'diarize=true'
```

不传 `lane` 时仍走 GPU lane；`lane` 是路由提示，不会让没有 diarization 能力的
Worker 变得能接。

## 三、客户端

- 位置：`C:\Users\<user>\AppData\Local\Programs\PlugScribe`
- 它只与 **NAS 服务端**通信（HTTP），不直连 worker、不需要 GPU
- 迁移服务器时只改客户端里的服务端地址，worker 与客户端互不感知

---

## 四、验收清单（每次部署都跑一遍）

| # | 检查 | 期望 |
|---|---|---|
| 1 | `curl <nas>:8188/healthz` | 200 |
| 2 | 契约套件 | 188 通过 / 0 失败 / 0 跳过 |
| 3 | 真音频（短） | completed，中文文本正确 |
| 4 | 真音频 + `diarize=true` | 有 `SPEAKER_00` |
| 5 | worker 心跳 | ≤ 30 秒 |
| 6 | `docker logs stt-hub-server` | 有 advisory 订阅行，无 `发布失败` |
| 7 | `/metrics` | `dispatcher_submitted` 随任务增长 |
| 8 | `conformance/lane_probe.py` | GPU/CPU subject、lane、job 均匹配，4/4 PASS |
| 9 | 两个真实 Worker 进程（synthetic 可选） | 各自 `begin` 200、ACK、任务 completed |

---

## 五、七个必踩的坑（都验证过）

1. **ffmpeg 不在 SYSTEM 的 PATH**：服务里必须 `set "PATH=...ffmpeg\bin;%PATH%"`，
   否则任务 3 秒 failed，日志只有 `stream decode failed, falling back to whisperx.load_audio`。
2. **pip 会把 cu124 的 torch 换成 CPU 版**：装完 whisperx 必须回填
   `--force-reinstall --no-deps torch-2.6.0+cu124*.whl`。
3. **torchvision 版本必须配 torch**：0.23 配 torch 2.8，配 2.6 会报
   `operator torchvision::nms does not exist`，而 transformers 会把它伪装成
   `Could not import module 'Pipeline'`。
4. **拷贝 HF 缓存不能用 robocopy**，也不能用不带 `-h` 的 tar：软链接会变成 0 字节文件。
5. **缓存路径多一层**：解压后是 `hf-cache\huggingface\hub`，只改 `HF_HOME` 会报
   `LocalEntryNotFoundError: Cannot find an appropriate cached snapshot folder`。
6. **两个 worker 抢同一 durable consumer**：切换时 WSL 侧 systemd 与计划任务都会拉起旧 worker，
   必须 `systemctl disable` + `schtasks /disable` 后再启 Windows 服务。
7. **WinSW 不捕获 cmd 子进程输出**：`.out.log` 恒为 0 字节，必须在 cmd 里重定向。
