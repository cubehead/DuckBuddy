# DuckBuddy R16：Flutter / WebRTC 对照与验证

基线：`opi-image-r16`（`4f95c07`）。仅尝试在可信私有局域网使用。当前不替换板端服务、DDS/DTB、串口、HAT 配置、动作模型或训练代码。

| Flutter / V48 功能 | R16 实现与限制 |
| --- | --- |
| 画面、方向、WebRTC 延迟 | 使用 R16 共享预览和 `media.video` 方向元数据；延迟仍由 Flutter 从 WebRTC 连接统计。 |
| `robot.health`、主板/CPU/内存/温度 | mediad 独立采集主机数据；robotd 有回应就合并真实机器人状态，没有回应或超时就降级为仅主机信息。缺失不造值。 |
| ToF 测距 | 直接订阅 R16 `/tmp/tofd.sock`，沿用 Flutter 的 `tof.stream` / `tof.frame`。不依赖 robotd 或舵机，也不为缺失的传感器生成测距。 |
| `robot.features` | 返回 V48 schema 1；缺少实现的条目明确标注 `available:false` 和 `reason_code:"unsupported"`。 |
| 自主探索 | 客户端的 `robot.featureSet(autonomous)` 和旧 `robot.autonomous` 开关映射到原生 ducklife `life.event(roam)`。显示状态从 `life.state` 读回，不按请求推断。不直接写 robotd、不回退到 lifed。 |
| 追激光、追人、追鸭、抱起停步、M4 头部 IMU | 尚未接 R16 对应后端。不得显示已启用；直接请求返回“不支持”。未来接入时要验证模式互斥和退出行为。 |
| `media.recording.*` | 启停、状态推送、列表、分块下载；MP4/H.264 限 2 分钟、32 MiB/段、16 段。使用 R16 已有共享 JPEG 预览、最高取样 5 帧/秒；不用占摄像头设备、不录等待图。不承诺 V48 的 1080p、硬编或收音。 |
| 遥控运动、动作、换鞋对应步态、维护/舵机、切换/上传模型 | 现有 `--duckbuddy` 仍是马达只读桥。不开放这些命令，也不覆盖本机手柄或保护策略。 |
| BLE | 不在本次修改范围。 |

## 选配

- 在现有 `--duckbuddy` 启动参数基础上，加入 `--duckbuddy-recordings-dir /var/lib/duckbuddy-recordings` 才启用录像。目录需要预建、由 mediad 用户写入且权限为 0700。运行时需要 GStreamer 的 JPEG 解码、x264、H.264 parser 和 MP4 mux 插件。直接私网 ICE 主机候选路径未建立时，录像 RPC 会被拒绝。不要把 WebRTC 端口转发到公网上。
- `--duckbuddy-roam-socket /tmp/ducklife.sock` 仅在确认 R16 实机已运行真正的 ducklife MotionOwner 时选配。同用户或 root 的 Unix peer、原生状态以及 WebRTC 直连私网均须通过检查。socket 未就绪或仅有旧 lifed 时，自主选项不可用。绝不让 mediad 拉起控制守护进程或更改舵机保护。
- Flutter 接收端兼容规则：`available:false, reason_code:"unsupported"` 表示未实现，不能等同于 V48 暂未标定、可显式试用的跟随功能。

## 实机验证顺序

1. 保持舵机断开，先验证 Flutter 的画面重连、旋转、主机信息和功能列表。
2. 启用录像后录 3 秒。确认录制状态、停录、列表刷新和下载后直接播放。并行看预览，确认相机仍由 R16 的原服务持有。
3. 只在舵机、传感器和急停措施都已检查的空场地启用原生自主。核对 Flutter、R16 原网页和 ducklife 三处开/关状态。检查手柄接管、关闭、拒绝和回执丢失；不要重放未经确认的运动请求。
