"""Test lifecycle integration with an inert process; never connect to Ceph or real workers."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "tianshu.sh"
BACKEND = REPO / "backend"


class StorageProcessTests(unittest.TestCase):
    def test_start_is_idempotent_manual_stop_and_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tools = root / "tools"
            tools.mkdir()
            runtime = root / "runtime"
            runtime.mkdir()
            for name in ("result_lifecycle.py", "pdf_lifecycle.py"):
                (tools / name).symlink_to(BACKEND / name)
            (tools / "storage_service.py").write_text("import time\nwhile True: time.sleep(1)\n")
            (root / "config.json").write_text('{"retention_days":7}')
            (root / "ledger").touch()
            env = dict(
                os.environ,
                TIANSHU_SH_SOURCE_ONLY="1",
                TIANSHU_INSTANCE_ID="storage-test",
                MINERU_STORAGE_TOOLS=str(tools),
                MINERU_STORAGE_DIR=str(root / "storage"),
                MINERU_PDF_LEDGER=str(root / "ledger"),
                MINERU_STORAGE_CONFIG=str(root / "config.json"),
                RUNTIME_CONFIG_DIR=str(runtime),
            )
            script = """source "$1"
trap 'stop_storage >/dev/null 2>&1' EXIT
start_storage || exit 10
first=$(cat "$MINERU_STORAGE_DIR/service.pid")
start_storage || exit 11
[ "$(cat "$MINERU_STORAGE_DIR/service.pid")" = "$first" ] || exit 12
storage_running || exit 13
stop_storage || exit 14
TIANSHU_STORAGE_AUTORESTART=1 start_storage || exit 15
storage_running && exit 16
start_storage || exit 17
storage_running || exit 18
[ "$(cat "$MINERU_STORAGE_DIR/service.pid")" != "$first" ] || exit 19
"""
            result = subprocess.run(
                ["bash", "-c", script, "test", str(SCRIPT)],
                env=env,
                text=True,
                capture_output=True,
                timeout=60,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_api_start_waits_through_exec_identity_transition(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "api").mkdir()
            env = dict(
                os.environ,
                TIANSHU_SH_SOURCE_ONLY="1",
                TIANSHU_INSTANCE_ID="storage-test",
                RUNTIME_CONFIG_DIR=str(root),
            )
            command = """source "$1"
API_LOG_DIR="$2/api"; BACKEND_DIR="$2"
find_owned_listener() { return 1; }
port_listener_pids() { :; }
count=0
api_process_matches() { count=$((count+1)); [ "$count" -ge 3 ]; }
curl() { return 0; }
nohup() { /bin/sleep 1; }
sleep() { :; }
start_api
"""
            result = subprocess.run(
                ["bash", "-c", command, "test", str(SCRIPT), str(root)],
                env=env,
                text=True,
                capture_output=True,
                timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_persistent_config_and_explicit_environment_priority(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "tianshu.env").write_text("export API_PORT=8123\nexport MINERU_PDF_LEDGER=/tmp/test-ledger\n")
            base = dict(
                os.environ,
                TIANSHU_SH_SOURCE_ONLY="1",
                TIANSHU_INSTANCE_ID="storage-test",
                RUNTIME_CONFIG_DIR=str(root),
            )
            base.pop("API_PORT", None)
            base.pop("MINERU_PDF_LEDGER", None)
            for override, expected in ((None, "8123"), ("8999", "8999")):
                env = dict(base)
                if override:
                    env["API_PORT"] = override
                result = subprocess.run(
                    [
                        "bash",
                        "-c",
                        'source "$1"; [ "$API_PORT" = "$2" ] && [ "$MINERU_PDF_LEDGER" = /tmp/test-ledger ]',
                        "test",
                        str(SCRIPT),
                        expected,
                    ],
                    env=env,
                    text=True,
                    capture_output=True,
                    timeout=30,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
