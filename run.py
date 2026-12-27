"""从一组临时合成文件运行原始扫描与报告逻辑。"""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from memory_adapter import MemoryStore, Outbox
from relay import run_once


def demonstrate(case):
    failed = {"batch-a.csv"} if case == "transfer" else ()
    store = MemoryStore(reject=failed)
    client = Outbox(connected=False, refuse=case == "notify")
    with TemporaryDirectory(prefix="relay-") as folder:
        names = ["batch-a.csv", "batch-b.csv"]
        if case == "extra":
            names.append("batch-c.csv")
        for index, name in enumerate(names, start=1):
            (Path(folder) / name).write_text(f"sample,value\n{index},{index * 11}\n", encoding="utf-8")
        # 让所有合成文件进入首轮。部署脚本最初取的是启动时刻。
        cursor = run_once(folder, 0, store, client)
        print("接收目录中的文件数", len(store.directories.get("incoming", {})))
        print("本地通道接受的通知数", len(client.accepted))
        if client.attempts:
            positions = client.attempts[-1][1]["payload"]["files"]
            print("通知里的位置与状态", json.dumps(positions, ensure_ascii=False))
        if case in ("transfer", "notify"):
            print("\n恢复本地通道，再扫一次原目录。")
            store.reject.clear()
            client.refuse = False
            attempts = len(store.attempts)
            run_once(folder, cursor, store, client)
            print("恢复后重传的文件数", len(store.attempts) - attempts)
            print("累计接受的通知数", len(client.accepted))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="离线演练单轮文件上报")
    parser.add_argument("case", nargs="?", default="normal",
                        choices=("normal", "extra", "transfer", "notify"))
    demonstrate(parser.parse_args().case)
