from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1]/'fixtures/workspace/db2_archive.sh'


class Archive(unittest.TestCase):
    def test_rotation_requires_one_new_archived_file(self):
        with tempfile.TemporaryDirectory() as home:
            subprocess.run(['bash','-ec', '''
                source "$1"
                mkdir active archive
                echo old > archive/S0000001.LOG
                archive_boundary archive before
                if capture_segment before before; then exit 1; fi
                echo new > archive/S0000002.LOG
                archive_boundary archive after
                segment=$(capture_segment before after)
                test "$segment" = S0000002.LOG
                echo extra > archive/S0000003.LOG
                archive_boundary archive ambiguous
                if capture_segment before ambiguous; then exit 2; fi
                if archive_only "$segment" active archive; then exit 3; fi
                echo live > active/S0000002.LOG
                if archive_only "$segment" active archive; then exit 4; fi
                mv active/S0000002.LOG active/S0000004.LOG
                archive_only "$segment" active archive
                if archive_only S0000005.LOG active archive; then exit 5; fi
            ''','test',str(SCRIPT)],cwd=home,check=True)
