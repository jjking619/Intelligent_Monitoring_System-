#!/bin/bash
# start_optimized_ipc.sh

# 设置性能参数
sudo sh -c "echo 'performance' > /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"

# 增加网络缓冲区
sudo sysctl -w net.core.rmem_max=268435456
sudo sysctl -w net.core.wmem_max=268435456

# 启动程序
cd /home/pi
source ~/ipc_env/bin/activate  # 如果有虚拟环境
python ~/IPC/main.py