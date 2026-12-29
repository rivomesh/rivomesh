"""Exercise the two-process file contract without installing the Db2 SDK."""
from pathlib import Path
import subprocess
import tempfile
import unittest


class Db2Checkpoint(unittest.TestCase):
    def test_reopen_and_bad_length(self):
        include=Path(__file__).resolve().parents[1]/'fixtures/workspace'
        with tempfile.TemporaryDirectory() as work:
            subprocess.run(['cc','-std=c11','-Wall','-Werror','-I',include,'-xc','-','-o','probe'],
                           cwd=work,check=True,text=True,input=r"""
typedef struct { unsigned long long high,low; } db2LRI;
#include "db2_checkpoint.h"
int main(int argc,char **argv) {
    db2LRI wanted[2]={{7,~0ULL},{8,0}}, readback[2]={{0}};
    if(argc==2) return !store_bounds(wanted);
    return !load_bounds(readback) || memcmp(readback,wanted,sizeof(wanted));
}
""")
            def run(*args):
                return subprocess.run(['./probe',*args],cwd=work).returncode
            self.assertNotEqual(run(),0)
            self.assertEqual(run('write'),0)
            self.assertNotEqual(run('write'),0)
            self.assertEqual(run(),0)
            path=Path(work)/'fixture.lri'
            data=path.read_bytes()
            for bad in (b'',data[:-1],data+b'0'):
                path.write_bytes(bad)
                self.assertNotEqual(run(),0)
