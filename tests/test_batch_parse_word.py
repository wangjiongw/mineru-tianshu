from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import batch_parse_pdfs as bp


def test_classification_and_output_paths(tmp_path):
    for name in ['report.pdf', 'report.DOC', 'report.docx', 'skip.xlsx', 'skip.wps']:
        (tmp_path / name).touch()
    assert len(list(bp.iter_pdfs(tmp_path, True))) == 1
    assert {p.name for p in bp.iter_pdfs(tmp_path, True, True)} == {'report.pdf', 'report.DOC', 'report.docx'}
    assert len({bp.build_output_path(tmp_path, tmp_path / 'out', p)
                for p in bp.iter_pdfs(tmp_path, True, True)}) == 3


@pytest.mark.parametrize('extension', ['doc', 'docx'])
def test_word_converts_uploads_pdf_and_cleans_temporary(tmp_path, monkeypatch, extension):
    source = tmp_path / ('原件.' + extension)
    source.write_bytes(b'original word')
    monkeypatch.setattr(bp.sys, 'executable', str(tmp_path / 'python'))
    (tmp_path / 'libreoffice').touch()
    converted = []

    def run(command, **kwargs):
        assert kwargs['timeout'] == 300
        assert command[1].startswith('-env:UserInstallation=file:')
        assert Path(command[-1]).read_bytes() == b'original word'
        assert Path(command[-1]) != source
        pdf = Path(command[command.index('--outdir') + 1]) / '原件.pdf'
        pdf.write_bytes(b'%PDF-1.7 converted')
        converted.append(pdf)
        return SimpleNamespace(returncode=0, stdout='', stderr='')

    def post(_url, **kwargs):
        name, stream, mime = kwargs['files']['file']
        assert name == '原件.pdf' and mime == 'application/pdf'
        assert stream.read().startswith(b'%PDF-')
        assert kwargs['data']['backend'] == 'hybrid-auto-engine'
        return SimpleNamespace(ok=True, text='', status_code=200, json=lambda: {'task_id': 'word-task'})

    monkeypatch.setattr(bp.subprocess, 'run', run)
    monkeypatch.setattr(bp.requests, 'post', post)
    assert bp.submit_task('http://test', 'token', source, 'hybrid-auto-engine', 'auto', 'auto') == 'word-task'
    assert source.read_bytes() == b'original word'
    assert not converted[0].exists()


def test_failed_conversion_preserves_original(tmp_path, monkeypatch):
    source = tmp_path / 'bad.doc'
    source.write_bytes(b'broken')
    monkeypatch.setattr(bp.sys, 'executable', str(tmp_path / 'python'))
    (tmp_path / 'libreoffice').touch()
    monkeypatch.setattr(bp.subprocess, 'run', lambda *_a, **_k: SimpleNamespace(returncode=0, stdout='error', stderr=''))
    monkeypatch.setattr(bp.requests, 'post', lambda *_a, **_k: pytest.fail('must not upload failed conversion'))
    with pytest.raises(RuntimeError, match='conversion failed'):
        bp.submit_task('http://test', 'token', source, 'pipeline', 'auto', 'auto')
    assert source.read_bytes() == b'broken'
