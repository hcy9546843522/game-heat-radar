# game-heat-radar —— 采集 + 出榜一体镜像
#
# 只要 Python 运行时，不打包 data/：数据库与 raw 快照全部走 bind mount，
# 这样容器重建不会丢样本，也能在宿主机直接 sqlite3/拷贝备份。
FROM python:3.11-slim

# 采集侧要按北京时间判断「到点没有」，容器默认 UTC 会让调度整体偏 8 小时
ENV TZ=Asia/Shanghai \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple \
    PIP_TRUSTED_HOST=pypi.tuna.tsinghua.edu.cn

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py ./
COPY static/ ./static/

RUN mkdir -p /app/data

EXPOSE 8765

# 容器内必须监听 0.0.0.0，默认 127.0.0.1 时宿主机映射不进来
CMD ["python", "server.py", "--host", "0.0.0.0", "--port", "8765"]