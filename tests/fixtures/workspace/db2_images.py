"""Exercise the Db2 image reader against a jar or a local source overlay."""
import argparse
import os
from pathlib import Path
import struct
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parents[2]/'connectors/products/relational/ibm-db2/src/main/java/io/github/rivomesh/cdc'


NATIVE = HERE.parents[2]/'connectors/products/relational/ibm-db2/native'


def verify(jar, space, table, first, second, overlay=False, negatives=False):
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        sources = [HERE/'NativeDelivery.java', HERE/'Db2Range.java']
        if overlay:
            sources.extend([SOURCE/'Db2LogRange.java', SOURCE/'Db2LogReader.java', SOURCE/'Db2DmsDecoder.java'])
        subprocess.run(['javac','-proc:none','--release','21','-cp',jar,'-d',tmp,*sources], check=True)
        paths = [tmp/'capture',tmp/'resume']
        paths[0].write_text(first)
        paths[1].write_text(second)
        cmd = ['java','-cp',str(tmp)+os.pathsep+str(jar),'Db2Range',str(space),str(table),*paths]
        subprocess.run(cmd + (["simulate"] if negatives else []), check=True, timeout=45)
        if negatives:
            lines = second.splitlines()
            fields = lines[5].split()
            data = bytes.fromhex(fields[-1])
            for bad in (data[:-1],data+b'\0',data[:38]+b'\xff\xff'+data[40:],
                        data[:24]+b'\x02'+data[25:],data[:22]+b'\xff\xff'+data[24:]):
                paths[1].write_text(second.replace(fields[-1],bad.hex()))
                failed = subprocess.run(cmd, capture_output=True, text=True, timeout=45)
                if not failed.returncode or 'DB2_DMS_UNSUPPORTED_IMAGE' not in failed.stderr:
                    raise AssertionError('invalid Db2 image not rejected')
            print('PASS Db2 malformed, truncated, compressed and unrelated table images rejected')


def export(sample, *, sdk_pages=False, reader=None):
    """Test the actual C formatter. The prefix is a local stand-in, not the Db2 ABI."""
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        (tmp/'db2ApiDf.h').write_text("""
typedef struct {
    struct { unsigned long long part1, part2; } recordLRIType1;
    int sqlcode;
} db2ReadLogFilterData;
""")
        (tmp/'sqlutil.h').touch()
        (tmp/'export.c').write_text("""
#define DB2_FIXTURE_IMAGES
#include "db2_records.h"
int main(void) {
    size_t n = fread(buffer, 1, sizeof(buffer), stdin);
    puts("RANGE");
    records(n,7);
    puts("7/7");
    return 0;
}
""")
        subprocess.run(['cc','-std=c11','-I',tmp,'-I',HERE,'-I',NATIVE,tmp/'export.c','-o',tmp/'export'],check=True)
        raw = bytearray()
        for line in sample.splitlines()[1:-1]:
            lri, tx, kind, _, payload = line.split()
            offset=len(raw)
            raw.extend(struct.pack('<QQi4x',*map(int,lri.split('/')),0))
            body = b'' if payload == '-' else bytes.fromhex(payload)
            raw.extend(struct.pack('<IH26x6s2x',40+len(body),int(kind,16),bytes.fromhex(tx)))
            raw.extend(body)
            if reader:
                (reader/lri.split('/')[1]).write_bytes(raw[offset:])
        if reader:
            subprocess.run(['cc','-std=c11','-Wall','-Werror','-DCONTINUOUS','-I',tmp,'-I',NATIVE,
                            HERE/'db2_stub_pages.c','-o',reader/'poll'],check=True)
        result = subprocess.run([tmp/'export'],input=raw,capture_output=True,check=True)
        if result.stdout.decode()!=sample:
            raise AssertionError('C export changed headers or row bytes')
        for bad in (raw[:-1],raw+b'0'):
            if subprocess.run([tmp/'export'],input=bad,capture_output=True).returncode not in (2,3):
                raise AssertionError('C export accepted malformed range')
        if sdk_pages:
            subprocess.run(['cc','-std=c11','-Wall','-Werror','-I',tmp,'-I',HERE,'-I',NATIVE,
                            HERE/'db2_stub_pages.c','-o',tmp/'pages'],check=True)
            captures=[]
            for chunk in ('1','7'):
                run=subprocess.run([tmp/'pages',chunk],input=raw,cwd=tmp,capture_output=True,check=True)
                if run.stdout!=result.stdout:
                    raise AssertionError('paged SDK export differs from reference')
                captures.extend([run.stdout.decode(), (tmp/chunk).read_text()])
            return captures
        return result.stdout.decode()


def simulated(insert, delete):
    def row(op, note):
        prefix = struct.pack('<BBHH',1,op,3,7).ljust(26 if op in (164,165) else 20,b'\0')
        return prefix + struct.pack('<BBHBBHii',0,0,16,1,0,8,1,note)
    lines = ['RANGE']
    for i,(unit,kind,op,notes) in enumerate([
        (1,'004e',insert,[10]),(1,'0084',0,[]),
        (2,'004e',163,[10,999]),(2,'0041',0,[]),
        (3,'004e',163,[10,-20]),(3,'004e',delete,[-20]),(3,'0084',0,[])
    ]):
        payload = b''.join(row(op,n) for n in notes).hex() or '-'
        lines.append(f'7/{i} {unit:012x} {kind} {op} {payload}')
    return '\n'.join(lines+['7/7',''])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar',type=Path)
    parser.add_argument('--overlay',action='store_true')
    args = parser.parse_args()
    for insert,delete in ((162,161),(165,164)):
        print(f'SIMULATED insert={insert} delete={delete} overlay={args.overlay}',flush=True)
        sample = export(simulated(insert,delete))
        verify(args.jar,3,7,sample,sample,args.overlay,True)
