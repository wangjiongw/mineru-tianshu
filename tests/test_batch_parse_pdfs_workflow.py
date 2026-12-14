import io
import json
import sys
import zipfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import batch_parse_pdfs as bp


class Response:
    def __init__(self, payload=None, content=b''):
        self.payload = payload
        self.content = content

    def json(self):
        return self.payload

    def raise_for_status(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        pass

    def iter_content(self, _size):
        yield self.content


def archive_bytes(files):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, 'w') as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return stream.getvalue()


def install_api(monkeypatch, submissions, polls, downloads, *, outcome='completed', download_error=False):
    monkeypatch.setattr(bp.requests, 'get', lambda *_a, **_k: Response({'service': 'mineru-tianshu'}))

    def submit(*args):
        submissions.append(args[2].name)
        return 'task-' + args[2].stem

    def poll(_url, _token, task_id, *_args):
        polls.append(task_id)
        if isinstance(outcome, Exception):
            raise outcome
        return {'task_id': task_id, 'status': outcome, 'error_message': 'parse failed'}

    def download(directory, result, *_args):
        downloads.append(result['task_id'])
        if download_error:
            raise OSError('connection interrupted')
        directory.mkdir(parents=True, exist_ok=True)
        (directory / 'full.md').write_text('parsed')
        (directory / 'result.json').write_text('[]')
        (directory / '.mineru_artifacts_complete').write_text(result['task_id'])

    monkeypatch.setattr(bp, 'submit_task', submit)
    monkeypatch.setattr(bp, 'poll_task', poll)
    monkeypatch.setattr(bp, 'save_result', download)
    monkeypatch.setattr(bp, 'retry_task', lambda *_a: pytest.fail('must not requeue'))


def cli(tmp_path):
    source = tmp_path / 'input' / '期刊'
    source.mkdir(parents=True)
    (source / '论文.PDF').write_bytes(b'pdf')
    return ['--input-root', str(tmp_path / 'input'), '--output-root', str(tmp_path / 'output'),
            '--base-url', 'http://test', '--token', 'test-token']


def test_defaults_and_case_insensitive_scan(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    args = bp.build_parser().parse_args([])
    assert Path(args.input_root) == Path(bp.__file__).resolve().parents[1] / 'input'
    assert Path(args.output_root).name == 'output'
    assert args.recursive
    cli(tmp_path)
    assert len(list(bp.iter_pdfs(tmp_path / 'input', True))) == 1
    assert not list(bp.iter_pdfs(tmp_path / 'input', False))


def test_port_selection_precedence_and_validation(tmp_path, monkeypatch):
    monkeypatch.setenv('RUNTIME_CONFIG_DIR', str(tmp_path))
    monkeypatch.delenv('TIANSHU_URL', raising=False)
    monkeypatch.setenv('API_PORT', '8000')
    (tmp_path / 'api-port').write_text('8000 8003\n')
    assert bp.resolve_base_url(None) == 'http://127.0.0.1:8003'
    monkeypatch.setenv('TIANSHU_URL', 'http://environment/')
    assert bp.resolve_base_url(None) == 'http://environment'
    assert bp.resolve_base_url('http://explicit/') == 'http://explicit'
    monkeypatch.delenv('TIANSHU_URL')
    (tmp_path / 'api-port').write_text('bad value')
    with pytest.raises(ValueError, match='port record'):
        bp.resolve_base_url(None)


def test_success_resume_and_source_change(tmp_path, monkeypatch):
    args = cli(tmp_path)
    submitted, polled, downloaded = [], [], []
    install_api(monkeypatch, submitted, polled, downloaded)
    assert bp.main(args) == 0
    assert bp.main(args) == 0
    assert len(submitted) == len(polled) == len(downloaded) == 1
    summary = json.loads((tmp_path / 'output' / 'summary.json').read_text())
    assert summary['completed'] == 1
    assert summary['entries'][0]['relative_path'] == '期刊/论文.PDF'
    (tmp_path / 'input' / '期刊' / '论文.PDF').write_bytes(b'changed pdf')
    with pytest.raises(ValueError, match='Source or output changed'):
        bp.main(args)


@pytest.mark.parametrize('outcome,download_error,status', [
    ('completed', True, 'download_failed'),
    (TimeoutError('still running'), False, 'timeout'),
    (OSError('network'), False, 'query_failed'),
    ('failed', False, 'failed'),
])
def test_failures_preserve_task_id_and_resume_without_submission(tmp_path, monkeypatch, outcome, download_error, status):
    args = cli(tmp_path)
    submitted, polled, downloaded = [], [], []
    install_api(monkeypatch, submitted, polled, downloaded, outcome=outcome, download_error=download_error)
    assert bp.main(args) == 1
    state = bp.load_tasks(tmp_path / 'output' / 'batch_tasks.json')['期刊/论文.PDF']
    assert state['status'] == status
    assert state['task_id'] == 'task-论文'
    install_api(monkeypatch, submitted, polled, downloaded)
    assert bp.main(args) == 0
    assert len(submitted) == 1


def test_retry_only_confirmed_failure(tmp_path, monkeypatch):
    args = cli(tmp_path) + ['--max-retries', '1']
    install_api(monkeypatch, [], [], [], outcome='failed')
    retried = []
    monkeypatch.setattr(bp, 'retry_task', lambda *_a: retried.append(1))
    assert bp.main(args) == 1
    assert retried == [1]


@pytest.mark.parametrize('files', [
    {'root/full.md': 'text'},
    {'root/full.md': 'text', 'root/result.json': 'invalid'},
    {'root/full.md': '![missing](images/a.png)', 'root/result.json': '[]'},
    {'root/full.md': 'text', 'root/result.json': '[]', 'root/../../escape': 'bad'},
    {'root/full.md': 'text', 'root/result.json': '[]', '/absolute': 'bad'},
])
def test_bad_archive_does_not_replace_previous_result(tmp_path, monkeypatch, files):
    destination = tmp_path / 'paper'
    destination.mkdir()
    (destination / 'full.md').write_text('original')
    (destination / '.mineru_artifacts_complete').write_text('old')
    monkeypatch.setattr(bp.requests, 'get', lambda *_a, **_k: Response(content=archive_bytes(files)))
    with pytest.raises(ValueError):
        bp.download_task_results('http://test', 'token', 'new', destination)
    assert (destination / 'full.md').read_text() == 'original'
    assert (destination / '.mineru_artifacts_complete').read_text() == 'old'


@pytest.mark.parametrize('full,expected', [(False, 'canonical'), (True, 'all')])
def test_download_profile_and_atomic_publish(tmp_path, monkeypatch, full, expected):
    files = {'root/full.md': '![image](images/a.png)', 'root/result.json': '[]', 'root/images/a.png': b'image'}
    profiles = []

    def get(*_args, **kwargs):
        profiles.append(kwargs['params']['profile'])
        return Response(content=archive_bytes(files))

    monkeypatch.setattr(bp.requests, 'get', get)
    directory = tmp_path / 'paper'
    directory.mkdir()
    (directory / 'obsolete').write_text('old artifact')
    bp.save_result(directory, {'task_id': 'new'}, 'http://test', 'token', True, full)
    assert profiles == [expected]
    assert bp.is_output_complete(directory, True, 'new')
    assert not bp.is_output_complete(directory, True, 'old')
    assert not (directory / 'obsolete').exists()
    assert (directory / 'task_meta.json').exists()
    assert not list(tmp_path.glob('*.previous'))


def test_output_collisions_and_state_corruption(tmp_path):
    args = bp.build_parser().parse_args(cli(tmp_path))
    (tmp_path / 'input' / '期刊' / '论文.pdf').write_bytes(b'other')
    with pytest.raises(ValueError, match='collision'):
        bp.prepare_tasks(args, tmp_path / 'input', tmp_path / 'output', tmp_path / 'state.json')
    (tmp_path / 'state.json').write_text('{corrupt')
    with pytest.raises(ValueError, match='Invalid batch state'):
        bp.load_tasks(tmp_path / 'state.json')


@pytest.mark.parametrize('extra', [['--batch-size', '0'], ['--poll-interval', '-1'], ['--timeout', '0'], ['--max-retries', '-1']])
def test_invalid_parameters_fail_before_network(tmp_path, monkeypatch, extra):
    args = cli(tmp_path)
    monkeypatch.setattr(bp.requests, 'get', lambda *_a, **_k: pytest.fail('unexpected network'))
    with pytest.raises(ValueError):
        bp.main(args + extra)


def test_overlap_rejected_before_network(tmp_path):
    args = cli(tmp_path)
    with pytest.raises(ValueError, match='overlap'):
        bp.main(args + ['--output-root', str(tmp_path / 'input' / 'results')])


def test_wrong_service_never_receives_upload_or_credentials(tmp_path, monkeypatch):
    args = cli(tmp_path)
    monkeypatch.setattr(bp.requests, 'get', lambda *_a, **_k: Response({'service': 'another-service'}))
    monkeypatch.setattr(bp.requests, 'post', lambda *_a, **_k: pytest.fail('unexpected credential or PDF upload'))
    with pytest.raises(ValueError, match='not MinerU'):
        bp.main(args)


def test_different_folders_with_same_filename_and_scan_scope(tmp_path, monkeypatch):
    args = cli(tmp_path)
    second = tmp_path / 'input' / '另一刊'
    second.mkdir()
    (second / '论文.PDF').write_bytes(b'pdf2')
    install_api(monkeypatch, [], [], [])
    assert bp.main(args) == 0
    assert (tmp_path / 'output' / '另一刊' / '论文' / 'full.md').exists()
    assert (tmp_path / 'output' / '期刊' / '论文' / 'full.md').exists()
    (second / '论文.PDF').unlink()
    assert bp.main(args) == 0
    assert len(bp.load_tasks(tmp_path / 'output' / 'batch_tasks.json')) == 1


def test_changed_options_refuse_stale_resume(tmp_path, monkeypatch):
    args = cli(tmp_path)
    install_api(monkeypatch, [], [], [])
    assert bp.main(args) == 0
    with pytest.raises(ValueError, match='incompatible input/options'):
        bp.main(args + ['--backend', 'vlm-auto-engine'])


def test_positive_retry_limit_does_not_requeue_timeout(tmp_path, monkeypatch):
    args = cli(tmp_path) + ['--max-retries', '2']
    install_api(monkeypatch, [], [], [], outcome=TimeoutError('pending'))
    assert bp.main(args) == 1


def test_interrupted_download_keeps_previous_result(tmp_path, monkeypatch):
    class Interrupted(Response):
        def iter_content(self, _size):
            yield b'incomplete'
            raise OSError('interrupted')
    monkeypatch.setattr(bp.requests, 'get', lambda *_a, **_k: Interrupted())
    output = tmp_path / 'paper'
    output.mkdir()
    (output / 'full.md').write_text('previous')
    with pytest.raises(OSError):
        bp.download_task_results('http://test', 'token', 'id', output)
    assert (output / 'full.md').read_text() == 'previous'
    assert not (output / '.mineru_artifacts_complete').exists()


def test_publish_failure_restores_previous_directory(tmp_path, monkeypatch):
    content = archive_bytes({'root/full.md': 'new', 'root/result.json': '[]'})
    monkeypatch.setattr(bp.requests, 'get', lambda *_a, **_k: Response(content=content))
    output = tmp_path / 'paper'
    output.mkdir()
    (output / 'full.md').write_text('previous')
    rename = Path.rename

    def fail_publish(self, target):
        if self.name == 'result':
            raise OSError('publish failure')
        return rename(self, target)

    monkeypatch.setattr(Path, 'rename', fail_publish)
    with pytest.raises(OSError, match='publish failure'):
        bp.download_task_results('http://test', 'token', 'id', output)
    assert (output / 'full.md').read_text() == 'previous'
    assert not output.with_name('paper.previous').exists()


def test_move_source_and_resume_preserve_full_history(tmp_path, monkeypatch):
    args = cli(tmp_path) + ['--move-source']
    submitted = []
    install_api(monkeypatch, submitted, [], [])
    assert bp.main(args) == 0
    source = tmp_path / 'input' / '期刊' / '论文.PDF'
    archived = tmp_path / 'output' / '期刊' / '论文' / '论文.PDF'
    assert not source.exists()
    assert archived.read_bytes() == b'pdf'
    assert bp.main(args) == 0
    assert len(submitted) == 1
    state = bp.load_tasks(tmp_path / 'output' / 'batch_tasks.json')['期刊/论文.PDF']
    assert state['source_removed'] and state['archived_pdf'] == str(archived)
    assert state['source_sha256'] == bp.file_sha256(archived)


def test_move_failed_download_keeps_input(tmp_path, monkeypatch):
    args = cli(tmp_path) + ['--move-source']
    install_api(monkeypatch, [], [], [], download_error=True)
    assert bp.main(args) == 1
    assert (tmp_path / 'input' / '期刊' / '论文.PDF').is_file()


def test_existing_success_is_archived_without_submission(tmp_path, monkeypatch):
    args = cli(tmp_path)
    submitted, polled = [], []
    install_api(monkeypatch, submitted, polled, [])
    assert bp.main(args) == 0
    assert bp.main(args + ['--move-source']) == 0
    assert len(submitted) == len(polled) == 1
    assert not (tmp_path / 'input' / '期刊' / '论文.PDF').exists()


def test_archive_conflict_retains_source_and_retries_only_move(tmp_path, monkeypatch):
    args = cli(tmp_path)
    submitted, polled = [], []
    install_api(monkeypatch, submitted, polled, [])
    assert bp.main(args) == 0
    archived = tmp_path / 'output' / '期刊' / '论文' / '论文.PDF'
    archived.write_bytes(b'conflicting data')
    assert bp.main(args + ['--move-source']) == 1
    assert (tmp_path / 'input' / '期刊' / '论文.PDF').is_file()
    assert archived.read_bytes() == b'conflicting data'
    assert bp.load_tasks(tmp_path / 'output' / 'batch_tasks.json')['期刊/论文.PDF']['status'] == 'source_move_failed'
    archived.unlink()
    assert bp.main(args + ['--move-source']) == 0
    assert len(submitted) == len(polled) == 1


def test_copy_failure_never_unlinks_input(tmp_path, monkeypatch):
    args = cli(tmp_path)
    install_api(monkeypatch, [], [], [])
    assert bp.main(args) == 0
    def fail(*_a, **_k):
        raise OSError('disk full')
    monkeypatch.setattr(bp.shutil, 'copyfileobj', fail)
    assert bp.main(args + ['--move-source']) == 1
    assert (tmp_path / 'input' / '期刊' / '论文.PDF').read_bytes() == b'pdf'


def test_resume_after_unlink_before_final_checkpoint(tmp_path, monkeypatch):
    args = cli(tmp_path)
    install_api(monkeypatch, [], [], [])
    assert bp.main(args) == 0
    path = tmp_path / 'output' / 'batch_tasks.json'
    tasks = bp.load_tasks(path)
    item = tasks['期刊/论文.PDF']
    bp.archive_source_pdf(item, lambda: bp.save_tasks(path, tasks))
    assert not bp.load_tasks(path)['期刊/论文.PDF'].get('source_removed')
    assert bp.main(args + ['--move-source']) == 0
    assert bp.load_tasks(path)['期刊/论文.PDF']['source_removed']


def test_new_pdf_cannot_overwrite_archived_original(tmp_path, monkeypatch):
    args = cli(tmp_path) + ['--move-source']
    install_api(monkeypatch, [], [], [])
    assert bp.main(args) == 0
    (tmp_path / 'input' / '期刊' / '论文.pdf').write_bytes(b'different new PDF')
    with pytest.raises(ValueError, match='previously archived'):
        bp.main(args)
    assert (tmp_path / 'output' / '期刊' / '论文' / '论文.PDF').read_bytes() == b'pdf'


@pytest.mark.parametrize('extension', ['doc', 'docx'])
def test_word_original_archive_and_resume(tmp_path, monkeypatch, extension):
    args = cli(tmp_path) + ['--move-source', '--include-word']
    source = tmp_path / 'input' / '期刊' / ('论文.' + extension)
    (source.parent / '论文.PDF').rename(source)
    submitted = []
    install_api(monkeypatch, submitted, [], [])
    assert bp.main(args) == 0
    archived = tmp_path / 'output' / '期刊' / source.name / source.name
    assert archived.read_bytes() == b'pdf'
    assert not source.exists()
    assert bp.main(args) == 0
    assert len(submitted) == 1
