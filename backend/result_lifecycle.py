"""Version-pinned result restoration and leases; no initial production eviction."""
import contextlib
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import sqlite3
import stat
import time

import pdf_lifecycle as pdf

LOADED_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()

def runtime_status():
    return {"enabled": bool(directory()), "implementation_sha256": LOADED_SHA256}


def directory():
    value = os.getenv('MINERU_STORAGE_DIR')
    return Path(value) if value else None


def connect(root=None):
    root = Path(root) if root else directory()
    if root is None:
        raise ValueError('Storage service disabled')
    db = pdf.connect(root / 'storage.sqlite3')
    return db


def initialize(root):
    root = Path(root); root.mkdir(parents=True, exist_ok=True)
    db = connect(root)
    db.executescript('''
      CREATE TABLE IF NOT EXISTS results(
        path TEXT PRIMARY KEY, task_id TEXT NOT NULL, task_db TEXT NOT NULL,
        root TEXT NOT NULL, parse_id TEXT NOT NULL, manifest TEXT NOT NULL,
        state TEXT NOT NULL, restored_at TEXT, files_done INTEGER DEFAULT 0,
        bytes_done INTEGER DEFAULT 0, error TEXT, updated_at TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS result_state ON results(state);
      CREATE TABLE IF NOT EXISTS task_scan(task_id TEXT PRIMARY KEY,signature TEXT,state TEXT,error TEXT);
      CREATE INDEX IF NOT EXISTS task_scan_state ON task_scan(state);
      CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT);
      CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY,at TEXT,path TEXT,event TEXT,detail TEXT);
    '''); db.commit(); return db


@contextlib.contextmanager
def lock(path, root=None, exclusive=True, blocking=True):
    root = Path(root) if root else directory()
    if root is None:
        yield; return
    locks=root/'result_locks'; locks.mkdir(exist_ok=True)
    with (locks/hashlib.sha256(str(path).encode()).hexdigest()).open('a') as handle:
        flags = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        fcntl.flock(handle, flags | (0 if blocking else fcntl.LOCK_NB))
        yield


def event(db, path, name, detail=''):
    db.execute('INSERT INTO events(at,path,event,detail) VALUES(?,?,?,?)',(pdf.now(),str(path),name,detail))
    db.commit()


def manifest_files(entry):
    manifest=json.loads(entry['manifest'])
    if manifest['parse_id'] != entry['parse_id'] or manifest['task_id'] != entry['task_id']:
        raise ValueError('Result manifest identity mismatch')
    sha=manifest['pdf_sha256']; parse_id=entry['parse_id']
    if any(len(s)!=64 or any(c not in '0123456789abcdef' for c in s) for s in (sha,parse_id)):
        raise ValueError('Invalid result identity')
    names=set()
    for member in manifest['files']:
        rel=PurePosixPath(member['relative_path']); name=str(rel); digest=member['sha256']
        if rel.is_absolute() or '..' in rel.parts or name in ('','.','..') or name != member['relative_path'] or name in names:
            raise ValueError('Unsafe result member')
        if len(digest)!=64 or any(c not in '0123456789abcdef' for c in digest) or member['bytes']<0:
            raise ValueError('Invalid member digest/size')
        allowed={f'results/mineru/{sha}/{parse_id}/files/{name}',
                 f'pdfs/oa/by_sha256/{digest[:2]}/{digest}.pdf',f'pdfs/mineru/by_sha256/{digest[:2]}/{digest}.pdf'}
        if member['object_path'] not in allowed:
            raise ValueError('Unexpected result object path')
        names.add(name)
    if not names:
        raise ValueError('Empty result')
    return manifest['files']


def validate(entry):
    target=Path(entry['path']); root=Path(entry['root'])
    if not target.is_absolute() or target==root or not target.is_relative_to(root) or target.resolve()!=target or root.resolve()!=root:
        raise ValueError('Unsafe result directory')
    db=sqlite3.connect(Path(entry['task_db']).as_uri()+'?mode=ro',uri=True,timeout=10)
    try:
        row=db.execute('SELECT status,result_path FROM tasks WHERE task_id=?',(entry['task_id'],)).fetchone()
    finally: db.close()
    if row is None or row[0]!='completed' or row[1]!=str(target):
        raise ValueError('Task result was changed, cleared or deleted')
    return target


def bind(root, task, task_db, output_root, manifest):
    path=str(Path(task['result_path']).absolute())
    with lock(path,root):
        db=connect(root)
        try:
            old=db.execute('SELECT * FROM results WHERE path=?',(path,)).fetchone()
            if old and old['parse_id']==manifest['parse_id']:
                return
            if old and old['state'] in ('evicted','restoring','restored','evicting'):
                raise ValueError('Managed version changed; needs explicit reconciliation')
            entry=dict(path=path,root=str(output_root),task_id=task['task_id'],task_db=str(task_db),
                       parse_id=manifest['parse_id'],manifest=json.dumps(manifest))
            validate(entry); manifest_files(entry)
            db.execute('INSERT OR REPLACE INTO results(path,task_id,task_db,root,parse_id,manifest,state,updated_at) VALUES(?,?,?,?,?,?,?,?)',
                       (path,task['task_id'],str(task_db),str(output_root),manifest['parse_id'],json.dumps(manifest),'archived',pdf.now()))
            event(db,path,'archived')
        finally: db.close()


def request(task, activate=True):
    root=directory()
    if root is None or not task or not task.get('result_path') or task['result_path']=='CLEARED':
        return None
    path=task['result_path']
    # Do not wait behind a long restoration; its progress is durable in SQLite.
    db=connect(root)
    try:
        row=db.execute('SELECT * FROM results WHERE path=?',(path,)).fetchone()
        if not row or row['task_id']!=task['task_id'] or row['state']=='revoked': return None
        entry=dict(row); validate(entry)
        if entry['state']=='evicted' and activate:
            db.execute("UPDATE results SET state='restoring',error=NULL,updated_at=? WHERE path=? AND state='evicted'",(pdf.now(),path));db.commit()
            entry['state']='restoring'
        if entry['state'] in ('archived','restored') and not Path(path).is_dir():
            return dict(status='error',error='Unmanaged result disappearance; refusing automatic restoration')
        return dict(status=entry['state'],parse_id=entry['parse_id'],files_done=entry['files_done'],
                    files_total=len(manifest_files(entry)),bytes_done=entry['bytes_done'],error=entry['error'])
    finally: db.close()


@contextlib.contextmanager
def read_lease(task):
    root=directory()
    if root is None or not task or not task.get('result_path') or task['result_path']=='CLEARED':
        yield;return
    with lock(task['result_path'],root,exclusive=False):
        info=request(task,activate=False)
        if info and info['status'] not in ('archived','restored'):
            from fastapi import HTTPException
            raise HTTPException(503, detail={'storage': info}, headers={'Retry-After': '3'})
        yield


def revoke(task):
    root=directory()
    if root is None or not task or not task.get('result_path'): return
    path=task['result_path']
    with lock(path,root):
        db=connect(root)
        try:
            db.execute("UPDATE results SET state='revoked',updated_at=? WHERE path=? AND task_id=?",(pdf.now(),path,task['task_id']))
            event(db,path,'revoked')
        finally: db.close()


def find_task(path):
    root=directory()
    if root is None: return None
    db=connect(root)
    try:
        for parent in (Path(path),*Path(path).parents):
            row=db.execute('SELECT task_id,path FROM results WHERE path=?',(str(parent),)).fetchone()
            if row: return dict(task_id=row['task_id'],result_path=row['path'])
    finally:db.close()
    return None


def output_response(path, **kwargs):
    from fastapi import HTTPException
    from starlette.responses import FileResponse
    task=find_task(path)
    info=request(task)
    if info and info['status'] not in ('archived','restored'):
        raise HTTPException(503,detail={'storage':info},headers={'Retry-After':'3'})
    lease=read_lease(task);lease.__enter__()
    try:
        if not Path(path).is_file():raise FileNotFoundError(path)
        class Response(FileResponse):
            async def __call__(self,scope,receive,send):
                try:return await super().__call__(scope,receive,send)
                finally:lease.__exit__(None,None,None)
        return Response(str(path),**kwargs)
    except BaseException:
        lease.__exit__(None,None,None);raise


def fetch(member, target, network_root):
    target.parent.mkdir(parents=True,exist_ok=True)
    if target.exists() and target.stat().st_size==member['bytes'] and pdf.digest(target)==member['sha256']:
        return
    temporary=target.with_name(target.name+'.download')
    with pdf.network_slot(network_root):
        pdf.remote_command(['copyto','d_500t:earth_corpus/'+member['object_path'],str(temporary)],member['bytes'])
    if temporary.stat().st_size!=member['bytes'] or pdf.digest(temporary)!=member['sha256']:
        raise ValueError('Restored artifact checksum mismatch')
    with temporary.open('rb') as f:os.fsync(f.fileno())
    os.replace(temporary,target)


def restore_one(root, path, network_root, stop=None):
    with lock(path,root,blocking=False):
        db=connect(root)
        try:
            entry=dict(db.execute('SELECT * FROM results WHERE path=?',(path,)).fetchone())
            if entry['state']!='restoring':return
            target=validate(entry); members=manifest_files(entry)
            stage=target.parent/('.restore-'+entry['parse_id'])
            if stage.is_symlink():raise ValueError('Symlink staging directory')
            stage.mkdir(exist_ok=True)
            total=sum(m['bytes'] for m in members if not (stage/m['relative_path']).is_file() or (stage/m['relative_path']).stat().st_size!=m['bytes'] or pdf.digest(stage/m['relative_path'])!=m['sha256'])
            if shutil.disk_usage(stage).free < total+256*1024**2:raise OSError('Insufficient restoration space')
            done=0
            for i,member in enumerate(members):
                if stop and stop.is_set():return
                destination=stage/member['relative_path']
                if destination.resolve()!=destination:raise ValueError('Symlink result staging member')
                fetch(member,destination,network_root);done+=member['bytes']
                db.execute('UPDATE results SET files_done=?,bytes_done=?,updated_at=? WHERE path=?',(i+1,done,pdf.now(),path));db.commit()
            validate(entry)
            if target.exists():
                # A crash may occur after rename but before the SQLite commit.
                verify_local(target,members)
            else:
                verify_local(stage,members)
                stage.rename(target)
                fd=os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY)
                try:os.fsync(fd)
                finally:os.close(fd)
            tomb=target.parent/('.evict-'+entry['parse_id'])
            if tomb.exists():
                try:
                    verify_local(tomb,members,allow_subset=True)
                    shutil.rmtree(tomb)
                except Exception as exc:event(db,path,'quarantine_retained',str(exc))
            db.execute("UPDATE results SET state='restored',restored_at=?,error=NULL,updated_at=? WHERE path=?",(pdf.now(),pdf.now(),path))
            event(db,path,'restored')
        except Exception as exc:
            db.execute('UPDATE results SET error=?,updated_at=? WHERE path=?',(str(exc),pdf.now(),path));db.commit()
            raise
        finally:db.close()


def verify_local(target,members,allow_subset=False):
    if target.resolve()!=target or not target.is_dir():raise ValueError("Unsafe result root")
    expected={m['relative_path'] for m in members};actual=set();fingerprints={}
    for directory_name,dirs,files in os.walk(target,followlinks=False):
        for name in dirs:
            if (Path(directory_name)/name).is_symlink():raise ValueError('Symlink result directory')
        for name in files:
            file=Path(directory_name)/name;info=file.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1:raise ValueError('Unsafe result member')
            rel=str(file.relative_to(target));actual.add(rel)
            fingerprints[rel]=(info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)
    if (not allow_subset and actual!=expected) or not actual.issubset(expected):raise ValueError('Result member set changed')
    for member in members:
        if allow_subset and member['relative_path'] not in actual:continue
        file=target/member['relative_path']
        if file.stat().st_size!=member['bytes'] or pdf.digest(file)!=member['sha256']:raise ValueError('Result contents changed')
    return fingerprints


def cleanup(root,network_root,days=7):
    if isinstance(days,bool) or not isinstance(days,(float,int)) or not 0<days<36500:
        raise ValueError('Invalid result retention days')
    cutoff=datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(days=days)
    db=connect(root);count=0
    try:
        paths=[r[0] for r in db.execute("SELECT path FROM results WHERE state='restored' AND restored_at<=?",(cutoff.isoformat(),))]
        for path in paths:
            try:
                with lock(path,root,blocking=False):
                    entry=dict(db.execute('SELECT * FROM results WHERE path=?',(path,)).fetchone())
                    if entry['state']!='restored' or datetime.datetime.fromisoformat(entry['restored_at'])>cutoff:continue
                    target=validate(entry);members=manifest_files(entry)
                    before=verify_local(target,members)
                    import tempfile
                    with tempfile.TemporaryDirectory(dir=root,prefix='verify-result-') as temp:
                        for i,member in enumerate(members):fetch(member,Path(temp)/str(i),network_root)
                    if verify_local(target,members)!=before:raise ValueError('Result changed during remote verification')
                    validate(entry)
                    tomb=target.parent/('.evict-'+entry['parse_id'])
                    if tomb.exists():raise ValueError('Unreconciled result quarantine')
                    db.execute("UPDATE results SET state='evicting',updated_at=? WHERE path=?",(pdf.now(),path));event(db,path,'evicting')
                    target.rename(tomb)
                    shutil.rmtree(tomb)
                    db.execute("UPDATE results SET state='evicted',restored_at=NULL,files_done=0,bytes_done=0,updated_at=? WHERE path=?",(pdf.now(),path));event(db,path,'evicted');count+=1
            except BlockingIOError:continue
            except Exception as exc:
                event(db,path,'cleanup_error',str(exc))
    finally:db.close()
    return count


def reconcile(root):
    db=connect(root)
    try:
        rows=list(db.execute("SELECT * FROM results WHERE state='evicting'"))
        for row in rows:
            try:
                entry=dict(row)
                with lock(entry['path'],root):
                    target=validate(entry);tomb=target.parent/('.evict-'+entry['parse_id'])
                    # Keep partial quarantine private; reconstruct the complete version first.
                    if tomb.exists() and not target.exists():
                        verify_local(tomb,manifest_files(entry),allow_subset=True)
                        state='restoring'
                    elif target.exists():
                        verify_local(target,manifest_files(entry));state='restored'
                    else:state='evicted'
                    db.execute('UPDATE results SET state=?,updated_at=? WHERE path=?',(state,pdf.now(),entry['path']));event(db,entry['path'],'reconciled')
            except Exception as exc:
                db.execute('UPDATE results SET error=?,updated_at=? WHERE path=?',(str(exc),pdf.now(),row['path']))
                event(db,row['path'],'reconcile_error',str(exc))
    finally:db.close()


def child_result_leases(function):
    import functools
    @functools.wraps(function)
    def wrapped(*args, **kwargs):
        parent=kwargs.get('parent_task') or {}
        children=parent.get('children') or []
        with contextlib.ExitStack() as stack:
            for child in sorted(children,key=lambda t:str(t.get('result_path') or '')):
                info=request(child)
                if info and info['status'] not in ('archived','restored'):
                    raise FileNotFoundError('Child results are restoring; retry merge after restoration')
                stack.enter_context(read_lease(child))
            return function(*args,**kwargs)
    return wrapped
