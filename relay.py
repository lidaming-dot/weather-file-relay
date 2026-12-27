"""留存脚本节选。目录扫描、文件交接和两位置通知。外部服务由内存端口隔离。"""

import os
import json
import time
import uuid
import logging

from memory_adapter import DirectoryUnavailable, TransferError


def scan_new_files(directory, last_scan_time):
    new_files = []
    current_time = time.time()
    for filename in os.listdir(directory):
        filepath = os.path.join(directory, filename)
        if os.path.isfile(filepath):
            file_creation_time = os.path.getctime(filepath)
            if file_creation_time > last_scan_time:
                new_files.append(filepath)
    return new_files, current_time


def upload_file_via_ftp(store, file_path, remote_dir, remote_filename=None):
    try:
        with store.channel() as ftp:
            try:
                ftp.cwd(remote_dir)
            except DirectoryUnavailable as e:
                if str(e).startswith('550'):
                    print("建立内存目录。")
                    ftp.mkd(remote_dir)
                    ftp.cwd(remote_dir)
            upload_name = remote_filename if remote_filename else os.path.basename(file_path)
            with open(file_path, 'rb') as file:
                ftp.storbinary(f'STOR {upload_name}', file)
            print(f"已存入内存：{upload_name}")
            file_url = f"{upload_name}"
            return file_url
    except TransferError as e:
        print(f"文件传递失败：{e}")
        logging.error("文件传递失败：%s", e)
        return


def run_once(directory, last_scan_time, store, client):
    """从原主循环截取单轮，返回原代码更新后的扫描时间。"""
    remote_dir = "incoming"
    topic = "sample"

    try:
        if not client.is_connected():
            try:
                client.reconnect()
            except Exception as e:
                print("恢复连接失败。")
                logging.error("恢复连接失败：%s", e)

        new_files, last_scan_time = scan_new_files(directory, last_scan_time)

        url_list = []
        if new_files:
            print(f"本轮新增 {len(new_files)} 份文件。")
            for file in new_files:
                url = upload_file_via_ftp(store, file, remote_dir)
                print(f"位置：{url}")
                url_list.append(url)
            dict = {
                "sent_ms": int(time.time() * 1000),
                "message_id": f"{str(uuid.uuid4())}",
                "payload": {
                    "files": {
                        "first": url_list[0] if len(url_list) > 0 else None,
                        "second": url_list[1] if len(url_list) > 1 else None,
                        "status": 1
                    }
                }
            }
            msg = json.dumps(dict)
            result = client.publish(topic, msg)
            if result[0] == 0:
                print("通知已交给本地通道。")
            else:
                print("本地通道未接受通知。")
    except Exception as e:
        logging.error("本轮未完成：%s", e)
    return last_scan_time
