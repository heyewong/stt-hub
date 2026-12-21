# stt-hub

> **把现有 NAS 和电脑变成团队共享的语音转写基础设施。**
>
> *控制面常驻 NAS（几乎不占资源），主力机与闲置电脑按需接单；多个工具、脚本和成员共用同一套稳定、带说话人识别的转写服务。*

[**English**](README.md) | **简体中文**

![status](https://img.shields.io/badge/status-internal%20alpha-f59e0b)
![control plane](https://img.shields.io/badge/control%20plane-Rust-0f172a)
![workers](https://img.shields.io/badge/workers-Windows%20%7C%20macOS-2d3339)
![license](https://img.shields.io/badge/license-MIT-blue)

![stt-hub — 轻量、可恢复的团队共享语音转写基础设施](assets/readme/hero-zh.svg)

> **当前状态：早期预演（Internal Alpha）。** 尚未发布一键公开安装包；核心调度与双平台 Worker 已在真实 NAS、NVIDIA GPU（Windows）与 Apple Silicon（macOS）环境中稳定运行。

---

## 为什么需要 stt-hub？

在单台电脑上跑通 Whisper 很容易，但当小团队或工作室想把语音转写接入日常工作流时，往往会遇到这些麻烦：

- **算力机器不是专用服务器**：有独立显卡的电脑白天要剪片、修图、办公或跑其他任务，转写服务常驻会抢占显存和性能；机器休眠或关机时，接口直接报错。
- **多个工具各搞一套**：团队里的内部脚本、录音工具、内容整理流水线各自调用不同接口，重复实现上传、排队、重试和字幕导出。
- **长音频与多人对话难处理**：访谈、会议或双人节目录完后，不仅要转成文字，还需要直接区分“谁在说话”，否则后期人工核对极其耗时。
- **数据不想上云**：内部会议、未公开素材和客户录音希望留在本地局域网内处理，不依赖按分钟计费的第三方云端 API。

**stt-hub 的解法很简单**：在 NAS 上跑一个极轻量的 Rust 调度中心，把团队现有的 Windows 显卡机或 Mac 变成“随叫随到”的算力节点（Worker）。所有业务端只需对接一个标准 HTTP 接口。

---

## 核心亮点

- **极小的控制面开销**：调度服务由 Rust 编写，不捆绑庞大的 Python 运行时；常驻 NAS 内存占用仅几 MB。音频与结果分别按保留窗（默认 7 天 / 30 天）回收，不会拖慢 NAS 的存储，也不会无限堆积文件。
- **不干扰电脑正常使用**：Windows（桌面托盘）与 macOS（菜单栏 App）均支持**空闲退出 + 按需唤醒**。GPU 节点在空闲时彻底释放显存，不影响电脑日常办公、剪辑或娱乐；有新任务进入队列时自动拉起接单。
- **适合小团队与多端共享**：统一接口承接团队内多个应用与自动化工作流；支持 GPU 节点与 CPU 节点（如 Apple Silicon Mac）按能力分流接单，充分利用手头现有设备。
- **原生支持说话人识别（Speaker Diarization）**：输出分段自动附带匿名说话人标签（如 `SPEAKER_00` / `SPEAKER_01`），开箱适配会议记录、访谈整理与多人对话场景。
- **词级时间戳（canonical result v2）**：结果可携带 `segments[].words[]`，给出逐词 timing 与说话人归属。请求词级时间戳会做能力校验；Worker 没有对齐能力时明确失败，不降级成只含 segment 的结果。
- **任务持久化，重启不丢单**：音频上传返回 `202` 前即完成落盘；即使所有计算节点离线，任务也会安全排队，节点恢复后自动继续处理。支持幂等键（`Idempotency-Key`），客户端重试不会产生重复任务或重复结果。
- **兼容主流生态标准**：同时提供异步任务队列 API 与兼容 OpenAI `/v1/audio/transcriptions` 形状的同步/异步接口，现有工具链几乎无需改代码即可接入。

---

## 方案对比

| 维度 | **stt-hub** | 单机本地推理服务 | 云端商业转写 API |
| :--- | :--- | :--- | :--- |
| **部署形态** | 现有 NAS + 现有 PC / Mac | 绑定单台高配主机 | 厂商云端服务 |
| **主机日常干扰** | 极低（支持空闲退出与显存释放） | 常驻占满显存/内存 | 无 |
| **离线与抗抖动** | 任务持久排队，节点上线自动续跑 | 节点休眠/重启即请求失败 | 依赖外网稳定性 |
| **多端/团队共用** | 统一队列、统一鉴权、多产物导出 | 缺乏队列管理，易并发打爆 | 需自行封装管理层 |
| **说话人区分** | 原生支持，随结果直接输出 | 视具体项目而定，配置繁琐 | 通常需额外开启或加价 |
| **数据隐私** | 100% 留在本地内网 | 留在单机 | 音频需上传至第三方 |

---

## 适用边界与设计取舍

为了保持系统简单可靠，stt-hub 明确聚焦于**异步/批量高质量转写**，不追求成为大而全的重型平台：

- **适合谁**：希望零额外硬件成本搭建共享转写服务的**小型团队、内容工作室、独立开发者与 Homelab 玩家**。
- **不适合谁**：
  - 如果你只需要**实时语音听写/同传**（低延迟流式输入），当前版本不支持实时流式协议。
  - 如果你只有**单台机器自己用**，且不需要排队、离线恢复与多端共享，直接运行单机版 Whisper 工具会更省事。
  - **非多租户云集群**：当前定位为可信内网下的单控制面 + 多能力节点（GPU / CPU 分流），不内置复杂的多租户计费或跨机显存池调度。
  - **不是长期归档系统**：结果在保留窗（默认 30 天）内可读，到期后内容会被回收，Job 行仍可查询。如果你需要长期保存媒体/转写资产、版本或备份，请在过期前把结果持久化到自己的资产库（例如 media-archive 或 social-archive）。

---

## 质量与性能状态（2026-12-21，小样本基线）

这是一次有日期的小样本基线，**不是生产质量承诺**。三份中文双人会议样本
（15.8、31.8、40.1 分钟）通过 canonical API，在同一台 Apple M1 Pro（16 GB）
的 **CPU lane** 上跑完：`whisperx-large-v3`、中文对齐与 pyannote 说话人分离
（`lane=cpu`、`diarize=true`、`min_speakers=2`）。参考为飞书妙记 SRT 输出——
机器转录，不是人工金标准。

| 样本 | 音频 | CER 去标点 | CER 带标点 | 说话人全局一致性 | RTF | 峰值 RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 15.8 min | 14.38% | 20.05% | 96.81% | 1.89 | 6.73 GB |
| B | 31.8 min | 14.70% | 19.45% | 98.06% | 1.74 | 6.36 GB |
| C | 40.1 min | 14.61% | 19.35% | 97.24% | 1.74 | 6.77 GB |
| 微平均 | 87.7 min | **14.60%** | **19.52%** | **97.45%** | **1.77** | — |

微平均 CER 按参考字符数加权，说话人一致性按重叠秒加权。「说话人全局一致性」
是全局映射后的时间重叠一致率，**不是 DER**（DER 未测）。峰值 RSS 为 CPU lane
的 worker 进程树每 5 秒采样的最大值，CPU lane 无显存指标。上述数字只是同一
构建、同一台机器上的三份样本各跑一次，不构成生产质量或泛化结论。定义、边界
与复现说明见 [docs/benchmark.md](docs/benchmark.md)。

---

## 系统架构

```mermaid
flowchart LR
  C["团队工具 / CLI / 自动化工作流"] -->|"Bearer Token + Idempotency-Key"| S["stt-hub 控制面 (NAS)<br/>Rust · SQLite WAL"]
  S -->|"持久化任务队列"| J[("NATS JetStream")]
  J --> G["GPU 算力节点<br/>Windows / NVIDIA · WhisperX + pyannote"]
  J --> P["CPU 算力节点<br/>macOS Apple Silicon · WhisperX"]
  G -->|"提交结果"| S
  P -->|"提交结果"| S

```

* **数据不经队列中转**：音频文件直接流式保存在控制面存储中，消息队列仅传递轻量任务指令，保障内网传输效率与安全。
* **诚实的可靠投递**：采用“至少一次”投递语义；服务端统一管理任务状态、幂等记录与最终结果（JSON / TXT / SRT）。Worker 节点不保存唯一任务状态，当前 GPU / CPU 两条通道各接 1 个 Worker。结果在保留窗内以控制面为准；需要长期保存的调用方应在过期前自行持久化。

---

## 输出示例

任务完成后，可直接获取带时间戳与说话人标签的结构化 JSON，或直接下载 `.txt` / `.srt` 字幕文件：

```json
{
  "id": "tr_01j...",
  "status": "completed",
  "result": {
    "text": "完整转写文本...",
    "language": "zh",
    "segments": [
      { "start": 0.03, "end": 5.82, "speaker": "SPEAKER_00", "text": "我们先对一下本周的选题进度。" },
      { "start": 6.93, "end": 11.98, "speaker": "SPEAKER_01", "text": "好，初稿已经整理完了，下午发到群里。" }
    ]
  }
}

```

---

## API 概览

| 接口路径 | 模式 | 用途说明 |
| --- | --- | --- |
| `POST /v1/transcriptions` | 异步 | 上传本地音频文件创建任务（支持指定 `lane=gpu` 或 `lane=cpu`） |
| `POST /v1/transcriptions/from-url` | 异步 | 提交音频 URL，由服务端受控拉取后入队 |
| `GET /v1/transcriptions/{id}` | 查询 | 获取当前任务排队、处理进度或错误状态 |
| `GET /v1/transcriptions/{id}/result` | 结果 | 获取包含说话人分段的完整 JSON 结果 |
| `GET /v1/transcriptions/{id}/artifact/{json,txt,srt}` | 导出 | 直接下载持久化后的文本或字幕文件 |
| `POST /v1/transcriptions/{id}/cancel` | 控制 | 取消排队中或正在处理的任务 |
| `POST /v1/audio/transcriptions` | 兼容接口 | 兼容 OpenAI 生态格式（支持默认异步或开启同步返回模式） |

---

## 真实落地集成

在内部预演阶段，stt-hub 已作为统一语音底座接入多条工作流：

* **录音设备自动转写工作流**：硬件录音笔接入电脑后自动触发同步转写，快速生成带分段的结构化笔记。
* **音视频内容归档与分析管线**：批量处理双人对谈与播客素材，自动输出带 `SPEAKER_00` / `SPEAKER_01` 标识的逐字稿供后续分镜与内容拆解使用。
* **标准 SDK 与网关兼容**：已验证兼容官方 `openai` Python SDK（支持 `json`、`text`、`verbose_json`、`srt` 输出格式）及本地 API 聚合网关透传。

---

## 快速体验（预演版）

当前处于公开仓库整理阶段，完整部署脚本正在完善中：

1. **部署控制面（NAS）**：启动 `stt-hub` Server 与 NATS JetStream（详见 [部署手册](docs/deploy-playbook.md)）。
2. **接入算力节点（PC / Mac）**：
   - **Windows 节点**：参考 [Windows Worker 安装说明](deploy/windows/README.md)（支持系统托盘控制暂停/恢复与空闲退出）。
   - **macOS 节点**：参考 [macOS Worker 部署说明](deploy/macos/README.md)（支持菜单栏常驻管理）。
3. **提交第一个带说话人识别的转写任务**：

```bash
curl -sS -X POST http://<nas-ip>:8188/v1/transcriptions \
  -H 'Authorization: Bearer <client-token>' \
  -H 'Idempotency-Key: meeting-20261209-01' \
  -F 'file=@interview.wav' \
  -F 'model=whisperx-large-v3' \
  -F 'diarize=true'

```

*(默认优先分配至 `gpu` 节点；若希望在纯 CPU / Mac 节点运行，追加 `-F 'lane=cpu'` 即可。)*

---

## 路线图

* [x] Rust 轻量化控制面与 SQLite WAL 持久化存储
* [x] GPU（Windows）与 CPU（macOS）双通道并行接单
* [x] 真实中文多人对话场景的说话人分离验证
* [x] Worker 进程级空闲退出与按需自动唤醒（彻底释放显存）
* [x] 兼容 OpenAI 格式接口与多格式字幕/文本制品导出
* [ ] 长时间高并发与空闲唤醒稳定性压测
* [ ] 提供一键 Docker Compose 控制面部署模板
* [ ] 发布首个公开 GitHub Release 与双平台预编译安装包

---

## 社区、安全与数据边界

- **贡献**：见 [CONTRIBUTING.md](CONTRIBUTING.md)——MIT 许可证 + DCO 1.1 签署（无 CLA）；缺陷与功能模板在 `.github/ISSUE_TEMPLATE/`。
- **安全**：漏洞请通过[安全策略](SECURITY.md)私密报告——不要在公开 issue 中发布细节。支持为单维护者尽力而为，无 SLA。
- **行为准则**：[Contributor Covenant 3.0](CODE_OF_CONDUCT.md)。
- **数据与隐私**：存了什么、保留窗（默认输入 7 天 / 结果 30 天）、什么会离开你的网络、为什么说话人标签是匿名的——见 [docs/data-privacy.md](docs/data-privacy.md)。
- **支持配置**：[docs/support.md](docs/support.md)。

---

## 许可证

本项目基于 [MIT 许可证](LICENSE) 开源。贡献按 MIT 许可证接受，采用 Developer Certificate of Origin (DCO) sign-off，不要求 CLA；见 [CONTRIBUTING.md](CONTRIBUTING.md)。底层推理引擎与模型权重遵循各自原始许可证，详见 [licensing.md](docs/licensing.md)。
