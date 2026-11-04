# STT-Hub 部署手册（可复制）

三件东西：**NAS 服务端（Rust）**、**GPU worker（Windows 服务）**、**客户端**。
本手册只写「怎么从零装出一套能跑的系统」，不写历史；决策依据在 `docs/evidence/m1/`。

```
客户端 PlugScribe ──HTTP──▶ NAS 服务端 :8188 ──NATS :4222──▶ worker（Windows 服务）
                                    ▲                                │
                                    └──────────── 结果回传 ───────────┘
```

---

## 一、NAS 服务端（Rust）

### 1.1 前置

- NAS 上已有 Docker、`stt-hub_default` 网络、NATS 容器（`stt-hub-nats`）
- 需要一个存 token 的 env 文件；**不要把 token 写进 compose**

### 1.2 目录布局

```
/volume1/docker/stt-hub-rs/
├── src/                # 构建上下文：bin/stt-rust-ref + deploy/rust-server/Dockerfile*
├── data-prod/          # jobs.db + storage/（挂到容器 /data-prod）
└── server.env          # 运行时环境变量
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
STT_RUST_TOKEN_SECOND=<第二租户 token>
STT_RUST_BYPASS_CLIENTS=<逗号分隔的 bypass client id>
STT_RUST_WORKER_TOKEN=<worker token>
STT_RUST_GRANT_KEY_FILE=/run/secrets/grant_key      # 或 STT_RUST_GRANT_KEY
# 可选
STT_RUST_INLINE_RESULT_MAX_BYTES=1048576            # 内联结果上限
STT_RUST_STORAGE_HIGH_WATER_BYTES=0                 # 0=不限
STT_RUST_ADMIN=1                                    # 仅测试用
STT_RUST_SIMULATED_WORKER=1                          # 仅测试用（无 GPU 时）
```

### 1.4 构建与启动

```bash
# 预编译二进制路径（NAS 上不要现编译，会卡在拉镜像）
docker build -f deploy/rust-server/Dockerfile.prebuilt -t stt-hub-rs:dev .

docker run -d --name stt-hub-rs --restart unless-stopped \
  --network stt-hub_default \
  -p 8188:8080 \
  -v /volume1/docker/stt-hub-rs/data-prod:/data-prod \
  --env-file /volume1/docker/stt-hub-rs/server.env \
  stt-hub-rs:dev
```

### 1.5 验收

```bash
curl -s localhost:8188/healthz            # 200
curl -s localhost:8188/metrics | head     # 有 http_requests_total / jobs_by_status /
                                          # stt_hub_dispatcher_events_total / storage_bytes
docker logs stt-hub-rs | grep -E 'stream|consumer|advisory'
# 期望：
#   dispatch: stream STT_TASKS 已存在且参数一致
#   dispatch: consumer stt-worker 已存在且参数一致
#   dispatch: 已订阅投递耗尽 advisory: $JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.STT_TASKS.stt-worker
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
docker stop stt-hub-rs && docker start stt-hub-server   # 旧 Python 容器若仍保留
```

---

## 二、GPU worker（Windows 服务）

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
| 6 | `docker logs stt-hub-rs` | 有 advisory 订阅行，无 `发布失败` |
| 7 | `/metrics` | `dispatcher_submitted` 随任务增长 |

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
