"""Opt-in restoration and file leases for explicitly evicted PDF inputs."""
import configparser
import contextlib
import datetime
import fcntl
import functools
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import time
from urllib.parse import urlparse

LOADED_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def runtime_status():
    return {'enabled':bool(os.getenv('MINERU_PDF_LEDGER')), 'implementation_sha256':LOADED_SHA256}


@contextlib.contextmanager
def network_slot(directory):
    slots=Path(directory)/'network_slots';slots.mkdir(mode=0o700,exist_ok=True)
    deadline=time.monotonic()+900
    while True:
        for i in range(4):
            lock=(slots/str(i)).open('a')
            try:
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                lock.close();continue
            try:
                yield
            finally:
                lock.close()
            return
        if time.monotonic()>deadline:
            raise TimeoutError('PDF transfer slots busy')
        time.sleep(0.1)


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def digest(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for b in iter(lambda: f.read(4 * 1024**2), b''):
            h.update(b)
    return h.hexdigest()


def connect(path):
    db = sqlite3.connect(path, timeout=30, check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    return db


def initialize(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = connect(path)
    db.executescript('''CREATE TABLE IF NOT EXISTS entries(
      path TEXT PRIMARY KEY,root TEXT,sha256 TEXT,bytes INTEGER,md5 TEXT,object_path TEXT,
      task_db TEXT,task_id TEXT,instance TEXT,state TEXT,device INTEGER,inode INTEGER,
      mtime_ns INTEGER,ctime_ns INTEGER,verified_at TEXT,batch TEXT);
      CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY,at TEXT,path TEXT,event TEXT,detail TEXT);
      CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT);''')
    db.commit()
    return db


def record(db, path, event, detail=''):
    db.execute('INSERT INTO events(at,path,event,detail) VALUES(?,?,?,?)', (now(),str(path),event,detail))
    db.commit()


def business_task(entry):
    db = sqlite3.connect(Path(entry['task_db']).as_uri()+'?mode=ro', uri=True, timeout=10)
    try:
        row = db.execute('SELECT file_path,status FROM tasks WHERE task_id=?', (entry['task_id'],)).fetchone()
    finally:
        db.close()
    if row is None or row[0] != entry['path']:
        raise FileNotFoundError('Task was removed or its input changed')
    return row[1]


def validate_path(entry):
    path, root = Path(entry['path']), Path(entry['root'])
    if not path.is_absolute() or '..' in path.parts or path == root or not path.is_relative_to(root):
        raise ValueError('Invalid input path')
    if path.resolve() != path or root.resolve() != root:
        raise ValueError('Symlink inputs are not managed')
    if path.exists() and not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError('Not a regular PDF')
    return path


def remote_command(args, size=0):
    binary = shutil.which('rclone') or str(Path.home()/'.local/bin/rclone')
    env = dict(os.environ)
    config = configparser.ConfigParser(interpolation=None)
    config.read(Path.home()/'.config/rclone/rclone.conf')
    host = urlparse(config.get('d_500t','endpoint',fallback='')).hostname
    if host:
        env['NO_PROXY'] = env['no_proxy'] = env.get('NO_PROXY',env.get('no_proxy',''))+','+host
    # Allow the complete size at the per-operation limit, plus retries and network overhead.
    timeout = max(900, int(size/(8*1024**2)*3)+300)
    return subprocess.run([binary,*args,'--contimeout','10s','--timeout','60s','--retries','2',
                           '--low-level-retries','2','--bwlimit','8M','--s3-no-check-bucket'],
                          env=env,check=True,capture_output=True,text=True,timeout=timeout).stdout


def fetch(entry, destination):
    sha = entry['sha256']
    allowed = {f'pdfs/{origin}/by_sha256/{sha[:2]}/{sha}.pdf' for origin in ['oa','mineru']}
    if entry['object_path'] not in allowed:
        raise ValueError('Unexpected object key')
    remote_command(['copyto','d_500t:earth_corpus/'+entry['object_path'],str(destination)],entry['bytes'])
    if destination.stat().st_size != entry['bytes'] or digest(destination) != sha:
        raise ValueError('Remote restoration content mismatch')


@contextlib.contextmanager
def managed(path, ledger=None, restore=True, blocking=True):
    ledger = ledger or os.getenv('MINERU_PDF_LEDGER')
    if not ledger:
        yield None
        return
    path = str(Path(path).absolute())
    db = connect(ledger)
    try:
        row = db.execute('SELECT * FROM entries WHERE path=?',(path,)).fetchone()
        if row is None:
            yield None
            return
        locks = Path(ledger).parent/'locks'
        locks.mkdir(mode=0o700,exist_ok=True)
        with (locks/hashlib.sha256(path.encode()).hexdigest()).open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
            entry = dict(db.execute('SELECT * FROM entries WHERE path=?',(path,)).fetchone())
            target = validate_path(entry)
            if restore and not target.exists():
                if entry['state'] not in {'evicted','evicting'}:
                    raise FileNotFoundError('Missing file was not evicted by migration')
                business_task(entry)
                if shutil.disk_usage(target.parent).free < entry['bytes']+256*1024**2:
                    raise OSError('Insufficient restoration space')
                fd, temp = tempfile.mkstemp(prefix='.pdf-restore-',dir=target.parent)
                os.close(fd)
                temp = Path(temp)
                try:
                    with network_slot(Path(ledger).parent):
                        fetch(entry,temp)
                    business_task(entry)
                    validate_path(entry)
                    with temp.open('rb') as f:
                        os.fsync(f.fileno())
                    # link is no-clobber: a concurrent unmanaged writer wins over restoration.
                    os.link(temp,target)
                    directory_fd = os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY)
                    try:
                        os.fsync(directory_fd)
                    finally:
                        os.close(directory_fd)
                    db.execute("UPDATE entries SET state='restored' WHERE path=?",(path,))
                    record(db,path,'restored')
                finally:
                    temp.unlink(missing_ok=True)
            yield (db,entry)
    finally:
        db.close()


def evict(path, ledger, restored_before=None):
    with managed(path,ledger,restore=False,blocking=restored_before is None) as handle:
        if handle is None:
            raise ValueError('Path not in fixed batch')
        db, entry = handle
        target = validate_path(entry)
        if restored_before is not None:
            restored = db.execute("SELECT at FROM events WHERE path=? AND event='restored' ORDER BY id DESC LIMIT 1",
                                  (str(target),)).fetchone()
            if entry['state'] != 'restored' or restored is None:
                return 0
            if datetime.datetime.fromisoformat(restored[0]) > restored_before:
                return 0
        if entry['state'] in {'evicted','evicting'} and not target.exists():
            db.execute("UPDATE entries SET state='evicted' WHERE path=?",(str(target),))
            record(db,target,'eviction_reconciled')
            return 0
        if entry['state'] not in {'retained','restored'}:
            raise ValueError('Entry is not eligible')
        if business_task(entry) != 'completed':
            raise ValueError('Task no longer completed')
        info = target.stat()
        if info.st_nlink != 1:
            raise ValueError('Shared inode retained')
        if entry['state']=='retained' and (info.st_dev,info.st_ino,info.st_mtime_ns,info.st_ctime_ns) != (
                entry['device'],entry['inode'],entry['mtime_ns'],entry['ctime_ns']):
            raise ValueError('Input fingerprint changed')
        if info.st_size != entry['bytes'] or digest(target) != entry['sha256']:
            raise ValueError('Input content changed')
        # Fresh independent readback is required for each actual deletion, even with old receipts.
        with tempfile.TemporaryDirectory(prefix='pdf-check-',dir=Path(ledger).parent) as temp:
            with network_slot(Path(ledger).parent):
                fetch(entry,Path(temp)/'check.pdf')
        after = target.stat()
        if (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns) != (
                info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns) or business_task(entry)!='completed':
            raise ValueError('Input/task changed during verification')
        db.execute("UPDATE entries SET state='evicting',verified_at=? WHERE path=?",(now(),str(target)))
        record(db,target,'evicting')
        target.unlink()
        db.execute("UPDATE entries SET state='evicted' WHERE path=?",(str(target),))
        record(db,target,'evicted',json.dumps({'allocated_bytes':info.st_blocks*512}))
        return info.st_blocks*512


def revoke(path):
    with managed(path,restore=False) as handle:
        if handle:
            db, _ = handle
            db.execute("UPDATE entries SET state='revoked' WHERE path=?",(str(Path(path).absolute()),))
            record(db,path,'revoked_by_business_delete')


def input_task_lease(function):
    @functools.wraps(function)
    def wrapped(self, task, *args, **kwargs):
        lease = managed(task['file_path'])
        try:
            lease.__enter__()
        except Exception as exc:
            self.task_db.update_task_status(task['task_id'], 'failed',
                error_message='PDF restoration failed: '+str(exc), worker_id=self.worker_id)
            raise
        try:
            return function(self,task,*args,**kwargs)
        finally:
            lease.__exit__(None,None,None)
    return wrapped


def child_input_leases(function):
    @functools.wraps(function)
    def wrapped(self,parent_task_id,*args,**kwargs):
        with self.get_cursor() as cursor:
            cursor.execute('SELECT file_path FROM tasks WHERE parent_task_id=? ORDER BY file_path',(parent_task_id,))
            paths = [r[0] for r in cursor.fetchall()]
        with contextlib.ExitStack() as stack:
            for path in sorted(set(paths)):
                stack.enter_context(managed(path))
            return function(self,parent_task_id,*args,**kwargs)
    return wrapped


def leased_file_response(path, **kwargs):
    from starlette.responses import FileResponse
    lease = managed(path)
    lease.__enter__()
    try:
        if not Path(path).is_file():
            raise FileNotFoundError(path)
        class LeasedFileResponse(FileResponse):
            async def __call__(self, scope, receive, send):
                try:
                    return await super().__call__(scope, receive, send)
                finally:
                    lease.__exit__(None, None, None)
        return LeasedFileResponse(path=str(path), **kwargs)
    except BaseException:
        lease.__exit__(None, None, None)
        raise


def cleanup_restored(ledger, retention_days=7):
    """Expire only restored cache copies, never the initial cleanup candidates."""
    import math
    if isinstance(retention_days, bool) or not isinstance(retention_days, (int, float)) or not math.isfinite(retention_days) or retention_days <= 0:
        raise ValueError('retention_days must be a finite positive number')
    cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=retention_days)
    summary = dict(at=now(), retention_days=retention_days, checked=0, evicted=0,
                   allocated_bytes=0, busy=0, errors=0)
    db = connect(ledger)
    try:
        # Stream the ledger; evict rechecks state and restore time under the path lock.
        for row in db.execute("SELECT path FROM entries WHERE state='restored'"):
            path = row[0]
            summary['checked'] += 1
            try:
                allocated = evict(path, ledger, restored_before=cutoff)
                if allocated:
                    summary['evicted'] += 1
                    summary['allocated_bytes'] += allocated
            except BlockingIOError:
                summary['busy'] += 1
            except Exception as exc:
                summary['errors'] += 1
                print(json.dumps(dict(at=now(), path=path, error=str(exc))), flush=True)
    finally:
        db.close()
    return summary


def cleanup_loop(ledger, config_path):
    ledger = Path(ledger)
    # One cleaner per ledger, sharing the same per-path locks as the live backend.
    with (ledger.parent/'cleanup.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        while True:
            try:
                config = json.loads(Path(config_path).read_text())
                if set(config) != {'retention_days'}:
                    raise ValueError('Config must contain only retention_days')
                summary = cleanup_restored(ledger, config['retention_days'])
                temporary = ledger.parent/'cleanup_progress.json.tmp'
                temporary.write_text(json.dumps(summary, indent=2)+'\n')
                os.replace(temporary, ledger.parent/'cleanup_progress.json')
                print(json.dumps(summary), flush=True)
            except Exception as exc:
                print(json.dumps(dict(at=now(), error=str(exc))), flush=True)
            time.sleep(3600)


if __name__ == '__main__':
    import argparse
    parser=argparse.ArgumentParser(description='Restore only inputs explicitly evicted by the PDF migration ledger.')
    parser.add_argument('--ledger',required=True,type=Path)
    group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--path',type=Path)
    group.add_argument('--all-evicted',action='store_true')
    group.add_argument('--cleanup-loop',action='store_true')
    parser.add_argument('--cleanup-config',type=Path)
    args=parser.parse_args()
    if args.cleanup_loop:
        cleanup_loop(args.ledger, args.cleanup_config or args.ledger.parent/'cleanup_config.json')
        raise SystemExit(0)
    if args.path:
        paths=[str(args.path)]
    else:
        db=connect(args.ledger)
        paths=[r[0] for r in db.execute("SELECT path FROM entries WHERE state IN ('evicted','evicting') ORDER BY path")]
        db.close()
    for path in paths:
        with managed(path,args.ledger):
            if not Path(path).is_file():raise FileNotFoundError(path)
        print(json.dumps({'path':path,'status':'local_available'}),flush=True)
