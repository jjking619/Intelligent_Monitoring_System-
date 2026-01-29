#!/usr/bin/env python3
import atexit
import glob
import json
import os
import signal
import socket
import subprocess
import time
import threading

from smbus2 import SMBus
import paho.mqtt.client as mqtt

# ================== 实际修改的配置 ==================
# 网关（运行 Mosquitto + Node-RED 的 H1）IP
GATEWAY_IP = "10.55.83.35"          # <<< 网关IP
GATEWAY_PORT = 1883

# 本节点设备 ID
DEVICE_ID = "h1-sensecam-001"        # <<< 本设备ID

# I2C： /dev/i2c-9
I2C_BUS_NUM = 9

# BME280 地址：0x76
BME280_ADDR = 0x76

# USB 摄像头视频节点
VIDEO_DEV = "auto"

# mjpg-streamer：源码编译出来的路径（必须确认存在）
MJPG_BIN = "/home/pi/mjpg-streamer/mjpg-streamer-experimental/mjpg_streamer"
MJPG_WWW = "/home/pi/mjpg-streamer/mjpg-streamer-experimental/www"

# 摄像头流 URL：用于上报给网关（Dashboard 显示用）
# - 写死： "http://10.55.83.35:8080/?action=stream"
# - 自动：写 "auto"（自动取本机IP + 当前端口）
CAMERA_STREAM_URL = "auto"

# 默认摄像头端口（可被 camera_start params.port 覆盖）
DEFAULT_CAM_PORT = 8080

# ================== 新增：摄像头默认自启动 ==================
AUTO_START_CAMERA = True
AUTO_CAMERA_PARAMS = {
    "port": 8080,
    "width": 800,
    "height": 600,
    "fps": 15,
    "format": "MJPG"
}
# ============================================================

TELEMETRY_TOPIC = f"edge/v1/{DEVICE_ID}/telemetry"
CMD_TOPIC = f"edge/v1/{DEVICE_ID}/cmd"
ACK_TOPIC = f"edge/v1/{DEVICE_ID}/ack"

# 上传周期（秒），可由 set_interval 修改
_interval_lock = threading.Lock()
_upload_interval = 5.0  # 默认 5 秒

# mjpg-streamer 子进程
_cam_lock = threading.Lock()
_mjpg_proc = None

# mjpg-streamer 日志，便于排错
MJPG_LOG = f"/home/pi/IPC/logs/mjpg_streamer_{os.getpid()}.log"

# 运行时动态信息（本机IP / 实际视频节点 / 当前摄像头端口）
_runtime_lock = threading.Lock()
_runtime_ip = None
_runtime_video_dev = None
_runtime_cam_port = DEFAULT_CAM_PORT


def now_ms() -> int:
    return int(time.time() * 1000)


# ---------------- network / device auto-detect ----------------
def _guess_local_ip(prefer_peer_ip: str = None) -> str:
    """
    尽量拿到“对外可达”的本机 IP：
    - 优先：用 UDP connect 到网关IP（不发包）来推断本机出口IP
    - 兜底：hostname 解析
    """
    peer = prefer_peer_ip or GATEWAY_IP
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect((peer, 80))
        ip = s.getsockname()[0]
        s.close()
        if ip and not ip.startswith("127."):
            return ip
    except Exception:
        pass

    try:
        ip = socket.gethostbyname(socket.gethostname())
        if ip and not ip.startswith("127."):
            return ip
    except Exception:
        pass

    return "127.0.0.1"


def _detect_video_device() -> str | None:
    """
    自动探测 /dev/video*：
    - 优先使用 v4l2-ctl 命令查询设备信息来判断是否为可用的摄像头
    - 如果系统未安装 v4l2-ctl，则回退到尝试打开设备文件的方式
    """
    candidates = sorted(glob.glob("/dev/video*"))
    for dev in candidates:
        try:
            # 尝试使用v4l2-ctl查询设备信息，以判断是否为可用的摄像头
            result = subprocess.run(['v4l2-ctl', '-d', dev, '--info'], 
                                    stdout=subprocess.PIPE, 
                                    stderr=subprocess.PIPE, 
                                    timeout=5)
            if result.returncode == 0:
                return dev
        except subprocess.TimeoutExpired:
            continue
        except FileNotFoundError:
            # 如果系统没有安装v4l2-ctl，回退到尝试打开设备的方式
            try:
                fd = os.open(dev, os.O_RDONLY | os.O_NONBLOCK)
                os.close(fd)
                # 简单尝试打开成功就认为是可用的摄像头设备
                return dev
            except Exception:
                continue
        except Exception:
            continue
    return None


def _current_camera_url() -> str:
    """
    返回上报给网关用于 Dashboard 显示的 URL。
    CAMERA_STREAM_URL:
      - 如果是 "auto"：用 _runtime_ip + _runtime_cam_port 生成
      - 否则原样返回
    """
    global _runtime_ip, _runtime_cam_port

    if isinstance(CAMERA_STREAM_URL, str) and CAMERA_STREAM_URL.strip().lower() != "auto":
        return CAMERA_STREAM_URL.strip()

    with _runtime_lock:
        ip = _runtime_ip or _guess_local_ip(GATEWAY_IP)
        port = int(_runtime_cam_port or DEFAULT_CAM_PORT)

    return f"http://{ip}:{port}/?action=stream"


def _resolve_runtime_auto_fields():
    """
    在程序启动时做一次：
    - 计算本机IP
    - 选择视频节点（如果 VIDEO_DEV=auto 或写死的不存在）
    """
    global _runtime_ip, _runtime_video_dev

    with _runtime_lock:
        _runtime_ip = _guess_local_ip(GATEWAY_IP)

        if isinstance(VIDEO_DEV, str) and VIDEO_DEV.strip().lower() != "auto":
            if os.path.exists(VIDEO_DEV):
                _runtime_video_dev = VIDEO_DEV
            else:
                _runtime_video_dev = _detect_video_device()
        else:
            _runtime_video_dev = _detect_video_device()


def _get_video_dev_or_fail() -> str:
    with _runtime_lock:
        dev = _runtime_video_dev
    return dev


# ---------------- interval ----------------
def set_interval(seconds: float) -> float:
    global _upload_interval
    sec = float(seconds)
    sec = max(1.0, min(60.0, sec))  # 1~60s
    with _interval_lock:
        _upload_interval = sec
    return sec


def get_interval() -> float:
    with _interval_lock:
        return _upload_interval


# ---------------- camera process ----------------
def _mjpg_base_dir() -> str:
    return os.path.dirname(MJPG_BIN)


def camera_is_running() -> bool:
    global _mjpg_proc
    with _cam_lock:
        return _mjpg_proc is not None and _mjpg_proc.poll() is None


def camera_start(params: dict):
    """
    启动 mjpg-streamer（HTTP MJPEG）
    params 可包含：port,width,height,fps,format
    """
    global _mjpg_proc, _runtime_cam_port

    with _cam_lock:
        if camera_is_running():
            return False, "Camera already running"

        # 检查必要文件是否存在
        if not os.path.exists(MJPG_BIN):
            return False, f"File not found: {MJPG_BIN}"

        # 获取运行时视频设备
        video_dev = _get_video_dev_or_fail()
        if not video_dev:
            return False, "No video device available"

        # 创建日志目录（如果不存在）
        log_dir = os.path.dirname(MJPG_LOG)
        if log_dir and not os.path.exists(log_dir):
            os.makedirs(log_dir, exist_ok=True)

        # 设置默认参数
        params = params or {}
        width = int(params.get("width", 800))
        height = int(params.get("height", 600))
        fps = int(params.get("fps", 30))
        fmt = str(params.get("format", "MJPG"))
        port = int(params.get("port", DEFAULT_CAM_PORT))

        # 更新运行时端口
        with _runtime_lock:
            _runtime_cam_port = port

        base_dir = _mjpg_base_dir()
        input_so = os.path.join(base_dir, "input_uvc.so")
        output_so = os.path.join(base_dir, "output_http.so")

        if not os.path.exists(input_so):
            return False, f"plugin not found: {input_so}"
        if not os.path.exists(output_so):
            return False, f"plugin not found: {output_so}"
        if not os.path.exists(MJPG_WWW):
            return False, f"www not found: {MJPG_WWW}"

        # 拼接命令
        cmd = [
            MJPG_BIN,
            "-i", f"{input_so} -d {video_dev} -r {width}x{height} -f {fps} -m {fmt}",
            "-o", f"{output_so} -p {port} -w {MJPG_WWW}",
        ]

        # 写入日志
        logf = open(MJPG_LOG, "a")
        _mjpg_proc = subprocess.Popen(
            cmd,
            cwd=base_dir,
            stdout=logf,
            stderr=logf,
            start_new_session=True
        )

    time.sleep(0.2)
    if camera_is_running():
        return True, f"started port={port} {w}x{h}@{fps}"
    return False, f"start failed, see {MJPG_LOG}"


def camera_stop():
    global _mjpg_proc

    with _cam_lock:
        if _mjpg_proc is None or _mjpg_proc.poll() is not None:
            _mjpg_proc = None
            return True, "already stopped"

        try:
            os.killpg(os.getpgid(_mjpg_proc.pid), signal.SIGTERM)
            time.sleep(0.3)
            if _mjpg_proc.poll() is None:
                os.killpg(os.getpgid(_mjpg_proc.pid), signal.SIGKILL)
        finally:
            _mjpg_proc = None

    return True, "stopped"


# ---------------- cleanup on exit ----------------
def cleanup():
    try:
        if camera_is_running():
            ok, msg = camera_stop()
            print(f"[CLEANUP] camera_stop ok={ok} msg={msg}")
    except Exception as e:
        print(f"[CLEANUP] error: {e}")


atexit.register(cleanup)


def _handle_exit_signal(signum, frame):
    print(f"[EXIT] signal={signum}")
    cleanup()
    raise SystemExit(0)


signal.signal(signal.SIGINT, _handle_exit_signal)
signal.signal(signal.SIGTERM, _handle_exit_signal)


# ================== BME280（保持与之前一致） ==================
def u16_le(data, i):
    return data[i] | (data[i + 1] << 8)


def s16_le(data, i):
    v = u16_le(data, i)
    return v - 65536 if v > 32767 else v


class BME280:
    def __init__(self, bus: SMBus, addr=0x76):
        self.bus = bus
        self.addr = addr
        self._read_calibration()
        self._configure()
        self.t_fine = 0

    def _read_calibration(self):
        calib1 = self.bus.read_i2c_block_data(self.addr, 0x88, 26)
        calib2 = self.bus.read_i2c_block_data(self.addr, 0xE1, 7)

        self.dig_T1 = u16_le(calib1, 0)
        self.dig_T2 = s16_le(calib1, 2)
        self.dig_T3 = s16_le(calib1, 4)

        self.dig_P1 = u16_le(calib1, 6)
        self.dig_P2 = s16_le(calib1, 8)
        self.dig_P3 = s16_le(calib1, 10)
        self.dig_P4 = s16_le(calib1, 12)
        self.dig_P5 = s16_le(calib1, 14)
        self.dig_P6 = s16_le(calib1, 16)
        self.dig_P7 = s16_le(calib1, 18)
        self.dig_P8 = s16_le(calib1, 20)
        self.dig_P9 = s16_le(calib1, 22)

        self.dig_H1 = calib1[25]
        self.dig_H2 = s16_le(calib2, 0)
        self.dig_H3 = calib2[2]
        e4 = calib2[3]
        e5 = calib2[4]
        e6 = calib2[5]
        self.dig_H4 = (e4 << 4) | (e5 & 0x0F)
        self.dig_H5 = (e6 << 4) | (e5 >> 4)
        if self.dig_H4 > 2047:
            self.dig_H4 -= 4096
        if self.dig_H5 > 2047:
            self.dig_H5 -= 4096
        self.dig_H6 = calib2[6]
        if self.dig_H6 > 127:
            self.dig_H6 -= 256

    def _configure(self):
        self.bus.write_byte_data(self.addr, 0xF2, 0x01)
        self.bus.write_byte_data(self.addr, 0xF4, 0x27)
        self.bus.write_byte_data(self.addr, 0xF5, 0xA0)

    def read(self):
        data = self.bus.read_i2c_block_data(self.addr, 0xF7, 8)
        adc_p = (data[0] << 12) | (data[1] << 4) | (data[2] >> 4)
        adc_t = (data[3] << 12) | (data[4] << 4) | (data[5] >> 4)
        adc_h = (data[6] << 8) | data[7]

        t = self._compensate_t(adc_t)
        p = self._compensate_p(adc_p)
        h = self._compensate_h(adc_h)
        return t, h, p

    def _compensate_t(self, adc_t):
        var1 = (adc_t / 16384.0 - self.dig_T1 / 1024.0) * self.dig_T2
        var2 = ((adc_t / 131072.0 - self.dig_T1 / 8192.0) ** 2) * self.dig_T3
        self.t_fine = var1 + var2
        return self.t_fine / 5120.0

    def _compensate_p(self, adc_p):
        var1 = self.t_fine / 2.0 - 64000.0
        var2 = var1 * var1 * self.dig_P6 / 32768.0
        var2 = var2 + var1 * self.dig_P5 * 2.0
        var2 = var2 / 4.0 + self.dig_P4 * 65536.0
        var1 = (self.dig_P3 * var1 * var1 / 524288.0 + self.dig_P2 * var1) / 524288.0
        var1 = (1.0 + var1 / 32768.0) * self.dig_P1
        if var1 == 0:
            return 0.0
        p = 1048576.0 - adc_p
        p = (p - var2 / 4096.0) * 6250.0 / var1
        var1 = self.dig_P9 * p * p / 2147483648.0
        var2 = p * self.dig_P8 / 32768.0
        p = p + (var1 + var2 + self.dig_P7) / 16.0
        return p / 100.0

    def _compensate_h(self, adc_h):
        var_h = self.t_fine - 76800.0
        if var_h == 0:
            return 0.0
        var_h = (adc_h - (self.dig_H4 * 64.0 + self.dig_H5 / 16384.0 * var_h)) * (
            self.dig_H2 / 65536.0 * (1.0 + self.dig_H6 / 67108864.0 * var_h *
                                     (1.0 + self.dig_H3 / 67108864.0 * var_h))
        )
        var_h = var_h * (1.0 - self.dig_H1 * var_h / 524288.0)
        if var_h > 100.0:
            var_h = 100.0
        elif var_h < 0.0:
            var_h = 0.0
        return var_h


def read_sensor(bme: BME280) -> dict:
    t, h, p = bme.read()
    return {
        "temperature": round(float(t), 2),
        "humidity": round(float(h), 2),
        "pressure": round(float(p), 2),
    }


# ============================================================================

def build_telemetry(sensor: dict) -> dict:
    return {
        "deviceId": DEVICE_ID,
        "ts": now_ms(),
        **sensor,
        "capabilities": {"camera": True, "sensor_i2c": True},
        "camera": {"mjpg": _current_camera_url(), "running": camera_is_running()},
        "intervalSec": get_interval(),
    }


def publish_ack(client: mqtt.Client, cmd_id: str, typ: str, ok: bool, message: str, extra: dict = None):
    payload = {
        "ts": now_ms(),
        "deviceId": DEVICE_ID,
        "cmdId": cmd_id,
        "ok": ok,
        "type": typ,
        "message": message,
    }
    if extra:
        payload.update(extra)
    client.publish(ACK_TOPIC, json.dumps(payload, ensure_ascii=False), qos=1, retain=False)


def on_connect(client, userdata, flags, rc):
    print(f"[MQTT] connected rc={rc}")
    client.subscribe(CMD_TOPIC, qos=1)
    print(f"[MQTT] subscribed {CMD_TOPIC}")


def on_message(client, userdata, msg):
    try:
        cmd = json.loads(msg.payload.decode("utf-8", errors="ignore"))
        cmd_id = cmd.get("cmdId", "")
        typ = cmd.get("type", "")
        params = cmd.get("params", {}) or {}

        if typ == "set_interval":
            if "seconds" in params:
                value = params["seconds"]
            elif "sec" in params:
                value = params["sec"]
            elif "interval" in params:
                value = params["interval"]
            else:
                raise ValueError("missing params.seconds/sec/interval")

            new_sec = set_interval(value)
            publish_ack(client, cmd_id, typ, True, f"interval set to {new_sec}s")
            return

        if typ == "camera_start":
            ok, message = camera_start(params)
            publish_ack(
                client, cmd_id, typ, ok, message,
                extra={"camera": {"running": camera_is_running(), "mjpg": _current_camera_url()}}
            )
            return

        if typ == "camera_stop":
            ok, message = camera_stop()
            publish_ack(
                client, cmd_id, typ, ok, message,
                extra={"camera": {"running": camera_is_running(), "mjpg": _current_camera_url()}}
            )
            return

        publish_ack(client, cmd_id, typ, False, "unsupported cmd type")

    except Exception as e:
        payload = {
            "ts": now_ms(),
            "deviceId": DEVICE_ID,
            "ok": False,
            "message": f"cmd parse/handle error: {e}",
        }
        client.publish(ACK_TOPIC, json.dumps(payload, ensure_ascii=False), qos=1, retain=False)


def main():
    _resolve_runtime_auto_fields()

    print("[INIT] start h1_sensor_agent")
    print(f"[INIT] deviceId={DEVICE_ID}")
    print(f"[INIT] gateway={GATEWAY_IP}:{GATEWAY_PORT}")
    print(f"[INIT] cmd={CMD_TOPIC}")
    print(f"[INIT] telemetry={TELEMETRY_TOPIC}")
    print(f"[INIT] video_dev(resolved)={_get_video_dev_or_fail()}")
    with _runtime_lock:
        print(f"[INIT] local_ip(resolved)={_runtime_ip}")
        print(f"[INIT] cam_port(resolved)={_runtime_cam_port}")
    print(f"[INIT] camera_url(resolved)={_current_camera_url()}")
    print(f"[INIT] mjpg_bin={MJPG_BIN}")

    # ================== 新增：启动即默认开启摄像头 ==================
    if AUTO_START_CAMERA:
        ok, message = camera_start(AUTO_CAMERA_PARAMS)
        print(f"[INIT] auto camera_start ok={ok} msg={message}")
    # ================================================================

    bus = SMBus(I2C_BUS_NUM)
    bme = BME280(bus, BME280_ADDR)

    client = mqtt.Client(client_id=DEVICE_ID, clean_session=True)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(GATEWAY_IP, GATEWAY_PORT, keepalive=60)
    client.loop_start()

    try:
        while True:
            sensor = read_sensor(bme)
            telem = build_telemetry(sensor)
            client.publish(TELEMETRY_TOPIC, json.dumps(telem, ensure_ascii=False), qos=1, retain=False)
            print("[PUB]", telem)
            time.sleep(get_interval())
    finally:
        cleanup()
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
