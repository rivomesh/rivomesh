import unittest

import pg_live


class PostgresQualification(unittest.TestCase):
    def setUp(self):
        self.digest = 'b'*64
        self.runs = [dict(artifactSha256=self.digest, status='PASS', truncateReview=bool(i),
                          harnessSha256=pg_live.sha(pg_live.HARNESS), sourceImage='postgres:17.12',
                          sourceVersion='17.12', sourceImageId='sha256:'+'a'*64, failover=False,
                          cleanupExitCode=0, remaining=dict(containers=0, volumes=0, networks=0),
                          checks=list(checks)) for i, checks in enumerate(pg_live.CHECKS)]

    def test_requires_both_runs_and_every_check(self):
        pg_live.evidence(self.digest,self.runs)
        with self.assertRaises(ValueError):
            pg_live.evidence(self.digest,self.runs[:1])
        for run in self.runs:
            for marker in list(run['checks']):
                run['checks'].remove(marker)
                with self.assertRaises(ValueError):
                    pg_live.evidence(self.digest,self.runs)
                run['checks'].append(marker)

    def test_cannot_merge_different_artifacts_or_images(self):
        for field in ('sourceImageId','artifactSha256','harnessSha256'):
            with self.assertRaises(ValueError):
                pg_live.evidence(self.digest,[self.runs[0],dict(self.runs[1],**{field:'other'})])
