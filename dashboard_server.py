import http.server
import socketserver
import threading
import webbrowser
import os
from pathlib import Path

class DashboardServer:
    def __init__(self, host='0.0.0.0', port=8080):
        self.host = host
        self.port = port
        self.server = None
        self.thread = None
        
    def start(self):
        """启动HTTP服务器"""
        # 切换到dashboard文件所在目录
        base_dir = Path(__file__).parent
        
        class DashboardHandler(http.server.SimpleHTTPRequestHandler):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, directory=str(base_dir), **kwargs)
            
            def log_message(self, format, *args):
                # 自定义日志格式
                print(f"[Dashboard] {format % args}")
        
        self.server = socketserver.TCPServer((self.host, self.port), DashboardHandler)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.daemon = True
        self.thread.start()
        
        print(f"[Dashboard] 服务器启动在 http://{self.host}:{self.port}")
        print("[Dashboard] 访问地址: http://localhost:8080/dashboard.html")
        
        # 自动打开浏览器
        try:
            webbrowser.open(f'http://localhost:{self.port}/dashboard.html')
        except:
            pass
    
    def stop(self):
        """停止HTTP服务器"""
        if self.server:
            self.server.shutdown()
            self.server.server_close()
            print("[Dashboard] 服务器已停止")

if __name__ == "__main__":
    # 确保dashboard.html文件存在
    if not os.path.exists("dashboard.html"):
        print("错误: dashboard.html 文件不存在")
        print("请确保dashboard.html与dashboard_server.py在同一目录下")
        exit(1)
    
    server = DashboardServer(port=8080)
    
    try:
        server.start()
        print("\n按 Ctrl+C 停止服务器\n")
        
        # 保持主线程运行
        while True:
            import time
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n正在关闭服务器...")
        server.stop()