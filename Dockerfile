# 使用官方 Python 基础镜像
FROM python:3.9-slim

# 设置工作目录
WORKDIR /app

# 复制 requirements.txt 并安装依赖
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 将所有本地文件复制到容器中
COPY . .

# 容器启动时执行的默认命令
CMD ["python", "loaddatabase.py"]