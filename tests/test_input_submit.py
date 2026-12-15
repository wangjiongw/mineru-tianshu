import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts' / 'submit.sh'


def test_submit_wrapper_defaults_and_no_proxy(tmp_path):
    probe = tmp_path / 'python-probe'
    probe.write_text(f'#!{sys.executable}\n' + '''import json, os, sys
from requests.utils import get_environ_proxies
print(json.dumps({"args": sys.argv[1:], "user": os.getenv("TIANSHU_USER"),
"password": os.getenv("TIANSHU_PASS"), "token": os.getenv("TIANSHU_TOKEN"),
"proxies": get_environ_proxies("http://mineru.example:8001"),
"no_proxy": os.getenv("no_proxy"), "NO_PROXY": os.getenv("NO_PROXY")}))
''')
    probe.chmod(0o755)
    env = dict(os.environ, PYTHON_BIN=str(probe), TIANSHU_TOKEN='test-token')
    for key in ('http_proxy', 'https_proxy', 'all_proxy', 'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY'):
        env[key] = 'http://invalid-proxy.example:9999'
    result = subprocess.run(['bash', str(SCRIPT), 'http://mineru.example:8001'],
                            cwd=tmp_path, env=env, capture_output=True, text=True, check=True)
    data = json.loads(result.stdout)
    assert data['args'][:2] == ['-u', str(ROOT / 'scripts' / 'batch_parse_pdfs.py')]
    args = data['args'][2:]
    assert args[args.index('--input-root') + 1] == str(ROOT / 'input')
    assert args[args.index('--output-root') + 1] == str(ROOT / 'output')
    assert args[args.index('--base-url') + 1] == 'http://mineru.example:8001'
    assert '--recursive' in args and '--no-resume' not in args
    assert '--include-all-docs' in args and '--move-source' in args
    assert data['token'] == 'test-token'
    assert data['proxies'] == {} and data['no_proxy'] == data['NO_PROXY'] == '*'
    env.pop('TIANSHU_TOKEN')
    env.update(TIANSHU_USER='test-user', TIANSHU_PASS='test-pass')
    result = subprocess.run(['bash', str(SCRIPT), 'https://mineru.example', '--batch-size', '2'],
                            cwd=tmp_path, env=env, capture_output=True, text=True, check=True)
    data = json.loads(result.stdout)
    assert data['user'] == 'test-user' and data['password'] == 'test-pass'
    assert data['args'][-2:] == ['--batch-size', '2']
    assert env['HTTP_PROXY'] == 'http://invalid-proxy.example:9999'


def test_submit_wrapper_requires_address_and_auth():
    env = {k: v for k, v in os.environ.items() if k not in ('TIANSHU_USER', 'TIANSHU_PASS', 'TIANSHU_TOKEN')}
    assert subprocess.run(['bash', str(SCRIPT)], capture_output=True).returncode == 2
    assert subprocess.run(['bash', str(SCRIPT), '127.0.0.1:8001'], capture_output=True).returncode == 2
    assert subprocess.run(['bash', str(SCRIPT), '--help'], capture_output=True).returncode == 0
    result = subprocess.run(['bash', str(SCRIPT), 'http://mineru.example:8001'],
                            env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True)
    assert result.returncode == 2
    assert '非交互运行' in result.stderr


def test_interactive_auth_is_passed_without_echoing_password(tmp_path):
    import pty
    import select

    probe = tmp_path / 'python-probe'
    probe.write_text(f'#!{sys.executable}\n' +
                     'import os\nassert os.environ["TIANSHU_USER"] == "test-user"\n'
                     'assert os.environ["TIANSHU_PASS"] == "test-pass"\nprint("auth-ok")\n')
    probe.chmod(0o755)
    env = {k: v for k, v in os.environ.items() if k not in ('TIANSHU_USER', 'TIANSHU_PASS', 'TIANSHU_TOKEN')}
    env['PYTHON_BIN'] = str(probe)
    master, slave = pty.openpty()
    process = subprocess.Popen(['bash', str(SCRIPT), 'http://mineru.example:8001'],
                               env=env, stdin=slave, stderr=slave, stdout=subprocess.PIPE)
    os.close(slave)
    transcript = b''
    try:
        for prompt, value in [('天枢用户名: ', b'test-user\n'), ('天枢密码（不回显）: ', b'test-pass\n')]:
            while prompt.encode() not in transcript:
                assert select.select([master], [], [], 5)[0], 'missing authentication prompt'
                transcript += os.read(master, 4096)
            os.write(master, value)
        output, _ = process.communicate(timeout=5)
        assert process.returncode == 0 and output.strip() == b'auth-ok'
        if select.select([master], [], [], 0)[0]:
            try:
                transcript += os.read(master, 4096)
            except OSError:
                pass
        assert b'test-pass' not in transcript
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        os.close(master)
