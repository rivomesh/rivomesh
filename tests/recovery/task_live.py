"""Shared lifecycle for loopback worker tests. The caller owns the temporary task home."""
from contextlib import contextmanager
import json
import os
import shutil
import subprocess
import time


def wait(check,seconds=90):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        try:
            if check():
                return
        except subprocess.CalledProcessError:
            pass
        time.sleep(.5)
    raise TimeoutError("condition not reached")


def expect_rows(process, read_rows, expected, *, seconds=35, log=None):
    """Wait for committed rows, failing promptly if the fixture worker exits."""
    def ready():
        if log is not None:
            failures = [line for line in log.read_text().splitlines()
                        if line.startswith('RIVOMESH_FAILURE_CONTEXT') and 'JOURNAL_BUSY' not in line]
            if failures:
                raise RuntimeError(str(failures)[:460])
        if process.poll() is not None:
            raise RuntimeError('worker stopped')
        return read_rows() == expected

    wait(ready, seconds)


@contextmanager
def worker(jar,home,env,config,*,driver=None):
    log=home/'log'
    (home/'task.json').write_text(json.dumps(config))
    with log.open('w') as stream:
        app = ['-jar',jar] if driver is None else ['-cp',str(jar)+os.pathsep+str(driver),'io.github.rivomesh.Main']
        p=subprocess.Popen(['java','-Xmx256m',*app,'run','task.json'],env=env,cwd=home,stdout=stream,stderr=subprocess.STDOUT)
        try:
            yield p
        except BaseException:
            print([line for line in log.read_text().splitlines() if line.startswith(('PIPELINE_DIAGNOSTIC','Exception','Caused by'))][-4:])
            raise
        finally:
            if p.poll() is None:
                p.kill()
            p.wait()


@contextmanager
def isolated_fault(home):
    """Restore the stopped worker's private journal so a paused job cannot mask the next fault."""
    saved=home/'saved'
    saved.mkdir()
    for item in home.glob('local*'):
        (shutil.copytree if item.is_dir() else shutil.copy2)(item,saved/item.name)
    if not list(saved.iterdir()):
        raise ValueError('missing journal')
    try:
        yield
    finally:
        for item in home.glob('local*'):
            shutil.rmtree(item) if item.is_dir() else item.unlink()
        for item in saved.iterdir():
            item.rename(home/item.name)
        saved.rmdir()
