"""本次新增的内存替身。没有网络连接、账号或远端文件路径。"""

import json
from contextlib import contextmanager


class TransferError(Exception):
    """演示中没有传完文件。"""


class DirectoryUnavailable(TransferError):
    """接收目录还不存在。"""


class MemoryStore:
    def __init__(self, *, reject=()):
        self.directories = {}
        self.reject = set(reject)
        self.attempts = []

    @contextmanager
    def channel(self):
        yield _Channel(self)


class _Channel:
    def __init__(self, store):
        self.store = store
        self.directory = None

    def cwd(self, name):
        if name not in self.store.directories:
            raise DirectoryUnavailable("550 目录不存在")
        self.directory = self.store.directories[name]

    def mkd(self, name):
        self.store.directories.setdefault(name, {})

    def storbinary(self, command, stream):
        action, _, name = command.partition(" ")
        if action != "STOR" or not name or self.directory is None:
            raise TransferError("存储指令不完整")
        self.store.attempts.append(name)
        if name in self.store.reject:
            raise TransferError("演练中断")
        self.directory[name] = stream.read()


class Outbox:
    """只记录本次进程内的通知尝试和本地接收结果。"""

    def __init__(self, *, connected=True, refuse=False, reconnect_fails=False):
        self.connected = connected
        self.refuse = refuse
        self.reconnect_fails = reconnect_fails
        self.reconnects = 0
        self.attempts = []
        self.accepted = []

    def is_connected(self):
        return self.connected

    def reconnect(self):
        self.reconnects += 1
        if self.reconnect_fails:
            raise ConnectionError("演练断开")
        self.connected = True

    def publish(self, topic, message):
        packet = (topic, json.loads(message))
        self.attempts.append(packet)
        if not self.connected or self.refuse:
            return (1, len(self.attempts))
        self.accepted.append(packet)
        return (0, len(self.attempts))
