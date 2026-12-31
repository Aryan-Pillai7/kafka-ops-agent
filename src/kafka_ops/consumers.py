# Starts, stops and restarts the workers that this project runs, and remembers how each one was started.
# A restart can only repeat a command from this list, so no request can run anything else.

import json
import os
import subprocess
import sys
import threading

import psutil

from kafka_ops import config

LOCK = threading.RLock()


class Workers:
    def __init__(self, folder=None):
        self.folder = folder or config.LOCAL / "workers"
        self.file = self.folder / "workers.json"

    def all(self):
        return json.loads(self.file.read_text()) if self.file.exists() else {}

    def start(self, name, arguments):
        with LOCK:
            self.stop(name)
            self.folder.mkdir(parents=True, exist_ok=True)
            options = (
                {"creationflags": subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP}
                if os.name == "nt"
                else {"start_new_session": True}
            )
            with open(self.folder / f"{name}.log", "ab") as log:
                process = subprocess.Popen(
                    [sys.executable, "-m", "kafka_ops.lab.worker", *map(str, arguments)],
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                    **options,
                )
            workers = self.all()
            workers[name] = {
                "arguments": [str(argument) for argument in arguments],
                "pid": process.pid,
                "started": psutil.Process(process.pid).create_time(),
            }
            self._save(workers)

    def stop(self, name):
        with LOCK:
            process = self.process(name)
            if process:
                process.terminate()
                try:
                    process.wait(10)
                except psutil.TimeoutExpired:
                    process.kill()
                    process.wait(10)

    def restart(self, name):
        with LOCK:
            self.start(name, self.all()[name]["arguments"])

    def forget(self, name):
        with LOCK:
            self.stop(name)
            workers = self.all()
            workers.pop(name, None)
            self._save(workers)

    def process(self, name):
        entry = self.all().get(name)
        if not entry:
            return None
        try:
            process = psutil.Process(entry["pid"])
            # Another program may have been given the same number since.
            same = abs(process.create_time() - entry["started"]) < 1
            return process if same and process.status() != psutil.STATUS_ZOMBIE else None
        except psutil.NoSuchProcess:
            return None

    def _save(self, workers):
        self.folder.mkdir(parents=True, exist_ok=True)
        partial = self.file.with_suffix(".tmp")
        partial.write_text(json.dumps(workers, indent=2))
        partial.replace(self.file)
