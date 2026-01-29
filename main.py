# optimized_ipc_main.py
import cv2
import numpy as np
import asyncio
import websockets
import time
import json
import threading
import queue
import paho.mqtt.client as mqtt
import logging
from datetime import datetime
from dataclasses import dataclass
from typing import Optional
import multiprocessing as mp

# ================== 配置区 ==================
@dataclass
class Config:
    # 视频参数
    FRAME_WIDTH = 640
    FRAME_HEIGHT = 480
    TARGET_FPS = 15  # 降低到15FPS
    MIN_FPS = 5      # 最低帧率
    
    # 网络参数
    WS_HOST = "0.0.0.0"
    WS_PORT = 9001
    MAX_CLIENTS = 10
    
    # MQTT
    MQTT_BROKER = "127.0.0.1"
    MQTT_PORT = 1883
    MQTT_TOPIC = "ipc/alarm"
    MQTT_LOG_TOPIC = "ipc/warning_log"
    
    # 运动检测
    MOTION_AREA_THRESHOLD = 2000  # 降低阈值
    ALARM_COOLDOWN = 3  # 缩短冷却时间
    
    # 编码参数
    JPEG_QUALITY = 60  # 降低质量节省带宽
    USE_HW_ACCEL = True  # 尝试硬件加速
    
    # 缓存
    FRAME_BUFFER_SIZE = 3  # 只缓存3帧
    
config = Config()

# ================== 日志配置 ==================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("/home/pi/ipc_alarm_optimized.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ================== 帧管理器 ==================
class FrameManager:
    """管理帧缓存和分发"""
    def __init__(self):
        self.latest_frame = None
        self.frame_lock = threading.Lock()
        self.frame_queue = queue.Queue(maxsize=config.FRAME_BUFFER_SIZE)
        self.frame_count = 0
        self.start_time = time.time()
        self.clients = set()
        
    def update_frame(self, frame_data):
        """更新最新帧（非阻塞）"""
        if not frame_data:
            return
            
        try:
            # 非阻塞放入队列
            self.frame_queue.put_nowait({
                'data': frame_data,
                'timestamp': time.time(),
                'seq': self.frame_count
            })
            self.frame_count += 1
        except queue.Full:
            # 丢弃最旧的一帧
            try:
                self.frame_queue.get_nowait()
                self.frame_queue.put_nowait({
                    'data': frame_data,
                    'timestamp': time.time(),
                    'seq': self.frame_count
                })
                self.frame_count += 1
            except:
                pass
    
    def get_frame(self, client_id=None):
        """获取帧（带客户端追踪）"""
        try:
            frame = self.frame_queue.get_nowait()
            return frame['data']
        except queue.Empty:
            return None
    
    def get_stats(self):
        """获取统计信息"""
        elapsed = time.time() - self.start_time
        fps = self.frame_count / elapsed if elapsed > 0 else 0
        queue_size = self.frame_queue.qsize()
        return {
            'fps': round(fps, 1),
            'total_frames': self.frame_count,
            'queue_size': queue_size,
            'clients': len(self.clients)
        }

# ================== 自适应帧率控制器 ==================
class FrameRateController:
    """自适应帧率控制"""
    def __init__(self):
        self.target_fps = config.TARGET_FPS
        self.actual_fps = 0
        self.frame_times = []
        self.last_frame_time = 0
        self.adjust_interval = 2.0  # 每2秒调整一次
        self.last_adjust_time = time.time()
        
    def should_capture(self):
        """决定是否应该捕获这一帧"""
        now = time.time()
        
        # 计算实际帧率
        if self.last_frame_time > 0:
            frame_time = now - self.last_frame_time
            self.frame_times.append(frame_time)
            if len(self.frame_times) > 30:
                self.frame_times.pop(0)
            
            # 计算当前实际帧率
            if len(self.frame_times) > 5:
                avg_frame_time = sum(self.frame_times) / len(self.frame_times)
                self.actual_fps = 1.0 / avg_frame_time if avg_frame_time > 0 else 0
        
        # 自适应调整
        if now - self.last_adjust_time > self.adjust_interval:
            self.adjust_frame_rate()
            self.last_adjust_time = now
        
        # 帧率控制
        if self.last_frame_time > 0:
            min_frame_interval = 1.0 / self.target_fps
            if now - self.last_frame_time < min_frame_interval:
                return False
        
        self.last_frame_time = now
        return True
    
    def adjust_frame_rate(self):
        """根据系统负载调整帧率"""
        import psutil
        cpu_percent = psutil.cpu_percent(interval=0.1)
        
        # 根据CPU使用率调整帧率
        if cpu_percent > 80 and self.target_fps > config.MIN_FPS:
            self.target_fps = max(config.MIN_FPS, self.target_fps - 2)
            logger.info(f"CPU负载高({cpu_percent}%)，降低帧率到 {self.target_fps}FPS")
        elif cpu_percent < 50 and self.target_fps < 25:
            self.target_fps = min(25, self.target_fps + 2)
            logger.info(f"CPU负载低({cpu_percent}%)，提高帧率到 {self.target_fps}FPS")

# ================== 优化的摄像头采集 ==================
class OptimizedCamera:
    def __init__(self, camera_id=0):
        self.camera_id = camera_id
        self.cap = None
        self.fps_controller = FrameRateController()
        self.running = True
        
        # 运动检测优化
        self.prev_frame = None
        self.bg_subtractor = cv2.createBackgroundSubtractorMOG2(
            history=100,  # 减少历史帧
            varThreshold=16,  # 降低阈值
            detectShadows=False  # 关闭阴影检测节省计算
        )
        
        # 编码优化
        self.encode_params = [cv2.IMWRITE_JPEG_QUALITY, config.JPEG_QUALITY]
        
        # 尝试硬件加速
        if config.USE_HW_ACCEL:
            self.setup_hw_accel()
    
    def setup_hw_accel(self):
        """尝试设置硬件加速"""
        try:
            # 检查是否支持硬件加速
            backend = cv2.CAP_ANY
            if cv2.videoio_registry.hasBackend(cv2.CAP_V4L2):
                backend = cv2.CAP_V4L2
            elif cv2.videoio_registry.hasBackend(cv2.CAP_FFMPEG):
                backend = cv2.CAP_FFMPEG
            
            self.cap = cv2.VideoCapture(self.camera_id, backend)
            logger.info(f"使用硬件加速后端: {backend}")
        except:
            self.cap = cv2.VideoCapture(self.camera_id)
            logger.warning("硬件加速不可用，使用默认后端")
    
    def init_camera(self):
        """初始化摄像头"""
        if not self.cap or not self.cap.isOpened():
            self.cap = cv2.VideoCapture(self.camera_id)
        
        # 设置摄像头参数
        self.cap.set(cv2.CAP_PROP_FRAME_WIDTH, config.FRAME_WIDTH)
        self.cap.set(cv2.CAP_PROP_FRAME_HEIGHT, config.FRAME_HEIGHT)
        self.cap.set(cv2.CAP_PROP_FPS, config.TARGET_FPS)
        
        # 设置缓冲大小（减少延迟）
        self.cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
        
        # 尝试设置MJPG格式（压缩更好）
        self.cap.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc('M', 'J', 'P', 'G'))
        
        if not self.cap.isOpened():
            raise RuntimeError(f"无法打开摄像头 ID {self.camera_id}")
        
        logger.info(f"摄像头初始化完成: {config.FRAME_WIDTH}x{config.FRAME_HEIGHT}@{config.TARGET_FPS}fps")
    
    def motion_detection_fast(self, frame):
        """快速运动检测（降低计算量）"""
        gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        
        # 降采样加速计算
        small = cv2.resize(gray, (160, 120))
        
        # 使用帧差法（比背景减除快）
        if self.prev_frame is not None:
            frame_diff = cv2.absdiff(small, self.prev_frame)
            _, thresh = cv2.threshold(frame_diff, 25, 255, cv2.THRESH_BINARY)
            
            # 计算运动区域
            motion_area = np.sum(thresh) / 255
            
            # 转换回原始尺寸的比例
            motion_area = motion_area * (config.FRAME_WIDTH/160) * (config.FRAME_HEIGHT/120)
            
            self.prev_frame = small
            return motion_area
        else:
            self.prev_frame = small
            return 0
    
    def capture_loop(self, frame_manager):
        """摄像头采集循环"""
        self.init_camera()
        
        logger.info("开始摄像头采集循环")
        frame_count = 0
        last_stat_time = time.time()
        
        while self.running:
            # 帧率控制
            if not self.fps_controller.should_capture():
                time.sleep(0.001)  # 短暂休眠
                continue
            
            # 读取帧
            ret, frame = self.cap.read()
            if not ret:
                time.sleep(0.01)
                continue
            
            frame_count += 1
            
            # 运动检测（每2帧检测一次）
            motion_area = 0
            if frame_count % 2 == 0:
                motion_area = self.motion_detection_fast(frame)
                
                if motion_area > config.MOTION_AREA_THRESHOLD:
                    # 触发报警
                    send_alarm(motion_area)
                    
                    # 在帧上绘制检测框
                    cv2.putText(frame, f"Motion: {int(motion_area)}", 
                              (10, 30), cv2.FONT_HERSHEY_SIMPLEX, 
                              0.7, (0, 0, 255), 2)
            
            # 编码帧（根据是否有运动调整质量）
            if motion_area > config.MOTION_AREA_THRESHOLD:
                # 运动时使用较高质量
                encode_params = [cv2.IMWRITE_JPEG_QUALITY, 75]
            else:
                # 静止时使用较低质量
                encode_params = [cv2.IMWRITE_JPEG_QUALITY, config.JPEG_QUALITY]
            
            # JPEG编码
            ret, jpeg = cv2.imencode(".jpg", frame, encode_params)
            if ret:
                frame_manager.update_frame(jpeg.tobytes())
            
            # 输出统计信息
            current_time = time.time()
            if current_time - last_stat_time > 5.0:
                stats = frame_manager.get_stats()
                logger.info(
                    f"采集统计: FPS={stats['fps']}, "
                    f"总帧数={stats['total_frames']}, "
                    f"队列大小={stats['queue_size']}, "
                    f"客户端={stats['clients']}"
                )
                last_stat_time = current_time
        
        self.cap.release()
    
    def stop(self):
        self.running = False

# ================== WebSocket服务器优化 ==================
class WebSocketServer:
    def __init__(self, frame_manager):
        self.frame_manager = frame_manager
        self.clients = {}
        self.client_lock = threading.Lock()
        self.running = True
        
    async def ws_handler(self, websocket, path):
        """WebSocket连接处理器"""
        client_id = id(websocket)
        # 发送欢迎信息
        await websocket.send(json.dumps({
            'type': 'init',
            'config': {
                'width': config.FRAME_WIDTH,
                'height': config.FRAME_HEIGHT,
                'fps': config.TARGET_FPS
            }
        }))
        with self.client_lock:
            self.frame_manager.clients.add(client_id)
            self.clients[client_id] = {
                'ws': websocket,
                'connected': True,
                'last_frame_time': time.time()
            }
        
        logger.info(f"[WS] 客户端连接: {client_id}, 总客户端数: {len(self.clients)}")
        
        try:
            # 发送欢迎信息
            await websocket.send(json.dumps({
                'type': 'init',
                'config': {
                    'width': config.FRAME_WIDTH,
                    'height': config.FRAME_HEIGHT,
                    'fps': config.TARGET_FPS
                }
            }))
            
            # 自适应发送循环
            last_sent_time = 0
            frames_sent = 0
            start_time = time.time()
            
            while self.clients.get(client_id, {}).get('connected', False):
                # 控制发送频率
                current_time = time.time()
                target_interval = 1.0 / config.TARGET_FPS
                
                if current_time - last_sent_time < target_interval:
                    await asyncio.sleep(0.001)
                    continue
                
                # 获取帧
                frame_data = self.frame_manager.get_frame(client_id)
                
                if frame_data:
                    try:
                        # 非阻塞发送
                        await asyncio.wait_for(
                            websocket.send(frame_data),
                            timeout=0.1  # 100ms超时
                        )
                        
                        last_sent_time = current_time
                        frames_sent += 1
                        
                        # 每30帧更新统计
                        if frames_sent % 30 == 0:
                            elapsed = time.time() - start_time
                            actual_fps = frames_sent / elapsed
                            logger.debug(f"客户端 {client_id} 发送FPS: {actual_fps:.1f}")
                    
                    except asyncio.TimeoutError:
                        logger.warning(f"客户端 {client_id} 发送超时")
                    except websockets.exceptions.ConnectionClosed:
                        break
                
                # 短暂休眠避免CPU过高
                await asyncio.sleep(0.001)
        
        except websockets.exceptions.ConnectionClosed:
            logger.info(f"[WS] 客户端断开: {client_id}")
        except Exception as e:
            logger.error(f"[WS] 客户端 {client_id} 错误: {e}")
        finally:
            with self.client_lock:
                if client_id in self.clients:
                    self.clients[client_id]['connected'] = False
                    del self.clients[client_id]
                self.frame_manager.clients.discard(client_id)
                logger.info(f"[WS] 客户端清理完成: {client_id}, 剩余客户端: {len(self.clients)}")
    
    async def start_server(self):
        """启动WebSocket服务器"""
        async with websockets.serve(
            lambda ws, path: self.ws_handler(ws, path),
            config.WS_HOST,
            config.WS_PORT,
            max_size=2**20,  # 1MB最大消息
            ping_interval=10,  # 10秒ping间隔
            ping_timeout=30,   # 30秒ping超时
            close_timeout=10   # 10秒关闭超时
        ):
            logger.info(f"[WS] 服务器启动在 ws://{config.WS_HOST}:{config.WS_PORT}")
            logger.info(f"[WS] 最大连接数: {config.MAX_CLIENTS}")
            
            # 保持服务器运行
            while self.running:
                await asyncio.sleep(1)
    
    def stop(self):
        self.running = False

# ================== MQTT客户端优化 ==================
class MQTTClient:
    def __init__(self):
        self.client = mqtt.Client()
        self.last_alarm_time = 0
        self.alarm_count = 0
        self.setup_client()
    
    def setup_client(self):
        """设置MQTT客户端"""
        # 设置遗嘱消息
        self.client.will_set("ipc/status", json.dumps({
            "status": "offline",
            "timestamp": time.time()
        }))
        
        # 设置回调
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        
        # 连接
        try:
            self.client.connect(config.MQTT_BROKER, config.MQTT_PORT, 60)
            self.client.loop_start()
            logger.info("MQTT客户端已连接")
        except Exception as e:
            logger.error(f"MQTT连接失败: {e}")
    
    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("MQTT连接成功")
            # 发布在线状态
            client.publish("ipc/status", json.dumps({
                "status": "online",
                "timestamp": time.time()
            }))
        else:
            logger.error(f"MQTT连接失败，代码: {rc}")
    
    def on_disconnect(self, client, userdata, rc):
        logger.warning(f"MQTT断开连接，代码: {rc}")
    
    def send_alarm(self, area):
        """发送报警（带频率限制）"""
        now = time.time()
        
        # 频率限制
        if now - self.last_alarm_time < config.ALARM_COOLDOWN:
            return
        
        self.alarm_count += 1
        self.last_alarm_time = now
        
        # 准备报警数据
        payload = {
            "type": "motion",
            "area": int(area),
            "count": self.alarm_count,
            "timestamp": int(now),
            "fps": config.TARGET_FPS
        }
        
        # 发送报警
        try:
            self.client.publish(config.MQTT_TOPIC, json.dumps(payload), qos=1)
            logger.info(f"[ALARM] 运动检测: area={area}, count={self.alarm_count}")
            
            # 发送日志
            log_payload = {
                "event": "motion_detected",
                "area": area,
                "timestamp": int(now),
                "level": "warning",
                "count": self.alarm_count
            }
            self.client.publish(config.MQTT_LOG_TOPIC, json.dumps(log_payload), qos=0)
        
        except Exception as e:
            logger.error(f"发送MQTT报警失败: {e}")
    
    def stop(self):
        try:
            self.client.publish("ipc/status", json.dumps({
                "status": "offline",
                "timestamp": time.time()
            }))
            self.client.loop_stop()
            self.client.disconnect()
        except:
            pass

# ================== 全局实例 ==================
frame_manager = FrameManager()
mqtt_client = MQTTClient()

def send_alarm(area):
    """发送报警（供摄像头线程调用）"""
    mqtt_client.send_alarm(area)

# ================== 主函数 ==================
def find_available_camera():
    """找到可用的摄像头"""
    logger.info("正在搜索可用摄像头...")
    
    # 优先尝试V4L2设备
    for i in range(10):
        device_path = f"/dev/video{i}"
        try:
            cap = cv2.VideoCapture(device_path, cv2.CAP_V4L2)
            if cap.isOpened():
                ret, frame = cap.read()
                cap.release()
                if ret:
                    logger.info(f"找到摄像头: {device_path}")
                    return device_path
        except:
            pass
    
    # 尝试索引
    for i in range(10):
        cap = cv2.VideoCapture(i)
        if cap.isOpened():
            ret, frame = cap.read()
            cap.release()
            if ret:
                logger.info(f"找到摄像头索引: {i}")
                return i
    
    logger.error("未找到可用摄像头")
    return None

def system_monitor():
    """系统监控线程"""
    import psutil
    
    while True:
        try:
            cpu_percent = psutil.cpu_percent(interval=5)
            memory = psutil.virtual_memory()
            
            # 发送系统状态
            status = {
                "cpu": cpu_percent,
                "memory": memory.percent,
                "timestamp": time.time()
            }
            
            # 警告日志
            if cpu_percent > 80:
                logger.warning(f"CPU使用率过高: {cpu_percent}%")
            
            if memory.percent > 85:
                logger.warning(f"内存使用率过高: {memory.percent}%")
            
            # 短暂休眠
            time.sleep(5)
        except Exception as e:
            logger.error(f"系统监控错误: {e}")
            time.sleep(10)

async def main():
    """主函数"""
    logger.info("=== 智能监控系统启动 ===")
    
    # 1. 查找摄像头
    camera_source = find_available_camera()
    if camera_source is None:
        logger.error("未找到可用摄像头，程序退出")
        return
    
    logger.info(f"使用摄像头: {camera_source}")
    
    # 2. 启动系统监控线程
    monitor_thread = threading.Thread(target=system_monitor, daemon=True)
    monitor_thread.start()
    
    # 3. 初始化摄像头
    try:
        camera = OptimizedCamera(camera_source)
    except Exception as e:
        logger.error(f"初始化摄像头失败: {e}")
        return
    
    # 4. 启动摄像头采集线程
    camera_thread = threading.Thread(
        target=camera.capture_loop,
        args=(frame_manager,),
        daemon=True
    )
    camera_thread.start()
    
    # 5. 启动WebSocket服务器
    ws_server = WebSocketServer(frame_manager)
    
    try:
        # 运行WebSocket服务器
        await ws_server.start_server()
    except KeyboardInterrupt:
        logger.info("收到中断信号，正在关闭...")
    except Exception as e:
        logger.error(f"服务器错误: {e}")
    finally:
        # 清理资源
        logger.info("正在清理资源...")
        camera.stop()
        ws_server.stop()
        mqtt_client.stop()
        
        # 等待线程结束
        camera_thread.join(timeout=2)
        
        logger.info("程序退出")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("程序被用户中断")
    except Exception as e:
        logger.error(f"程序异常退出: {e}")
        import traceback
        traceback.print_exc()