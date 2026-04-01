#!/usr/bin/env bash
set -e

echo "=== Step 1: 启动 pipeline 处理前 1000 条 ==="
poetry run python main.py run --limit 1000 &
PIPELINE_PID=$!

echo "=== Step 2: 等待进入 match 阶段后 kill ==="
while ! grep -q "Stage: match" logs/aniledger.log 2>/dev/null; do
    sleep 0.5
done
sleep 2
kill -9 $PIPELINE_PID
echo "=== Pipeline killed at PID $PIPELINE_PID ==="

echo "=== Step 3: 重启 pipeline ==="
poetry run python main.py run --limit 1000

echo "=== Step 4: 验证断点恢复 ==="
poetry run python main.py report
