import unittest
from capture_audit import plan


class Migration(unittest.TestCase):
    def test_preserve_checkpoints(self):
        def route(kind):
            return dict(capabilities=['INCREMENTAL'],operations=['INSERT','UPDATE','DELETE'],mechanism=kind,verification='PARTIALLY_VERIFIED',
                        requirements=['PRIMARY_KEY'],handoff='ONLINE')
        routes={('A','SOURCE','old'):route('TRANSACTIONAL_OUTBOX'),
                ('A','SOURCE','new'):route('LOGICAL_REPLICATION'),
                ('B','SOURCE','old'):route('APPEND_FEED')}
        tasks=[dict(task='auto',product='A',credential='secret'),
               dict(task='drift',product='A',activeRoute='old',captureRouteId='new'),
               dict(task='old',product='A',activeRoute='old'),
               dict(task='only',product='B',activeRoute='old'),
               dict(task='native',product='A',activeRoute='new')]
        output=list(plan(routes,tasks))
        self.assertNotIn('secret',str(output))
        self.assertEqual(['INSPECT_CHECKPOINT','INSPECT_CHECKPOINT','REBASE_REQUIRED',
                          'KEEP_COOPERATIVE','KEEP_NATIVE_OR_STREAM'],[x['decision'] for x in output])
        self.assertEqual('new',output[2]['candidate'])


    def test_no_downgrade(self):
        old=dict(capabilities=['INCREMENTAL','SNAPSHOT_AND_INCREMENTAL'],operations=['INSERT','DELETE'],
                 mechanism='APPEND_FEED',verification='VERIFIED',requirements=[],handoff='ONLINE')
        for loss in (dict(operations=['INSERT']),dict(capabilities=['INCREMENTAL']),dict(verification='EXPERIMENTAL')):
            candidate=dict(old,mechanism='TRANSACTION_LOG',**loss)
            routes={('A','SOURCE','old'):old,('A','SOURCE','new'):candidate}
            row=next(plan(routes,[dict(product='A',task='one',activeRoute='old')]))
            self.assertEqual(row['decision'],'KEEP_COOPERATIVE')


class Gate(unittest.TestCase):
    def test_gate(self):
        from release_gate import blockers
        tasks=[dict(id=f'WS-{i}',status='DONE',releaseStatus='READY',verificationStatus='VERIFIED') for i in range(76,97)]
        row=dict(product='A',role='SOURCE',routeId='X',declared='VERIFIED',liveComplete=True)
        self.assertEqual(['WS-50'],blockers(tasks,[row]))
        tasks.insert(0,dict(id='WS-50',status='DONE',releaseStatus='READY',verificationStatus='VERIFIED'))
        self.assertFalse(blockers(tasks,[row]))
        for patch in (dict(verificationStatus='SIMULATED'),dict(releaseStatus='BLOCKED'),
                      dict(releaseStatus=None),dict(releaseDependsOn=['WS-999'])):
            self.assertEqual(['WS-50'],blockers([dict(tasks[0],**patch),*tasks[1:]],[row]))
        self.assertTrue(blockers(tasks,[]))
        self.assertTrue(blockers(tasks,[dict(row,liveComplete=False)]))
        self.assertTrue(blockers(tasks,[dict(row,declared='SIMULATED')]))
        self.assertEqual(['WS-96'],blockers(tasks[:-1],[row]))


class Feasibility(unittest.TestCase):
    def test_no_inference_from_target_or_snapshot(self):
        from feasibility import classify
        def route(key,cap):
            return dict(routeId=key,mechanism=key,capabilities=[cap],verification='VERIFIED',requirements=[])
        rows=list(classify({
            ('A','SOURCE','old'):route('APPEND_FEED','INCREMENTAL'),
            ('A','SOURCE','slot'):route('LOGICAL_REPLICATION','INCREMENTAL'),
            ('B','SOURCE','publish'):route('APPEND_FEED','INCREMENTAL'),
            ('C','SINK','sink'):route('TARGET_APPLY','TARGET_APPLY'),
            ('D','SOURCE','file'):route(None,'SNAPSHOT')}))
        self.assertEqual(['NATIVE_PATH','NATIVE_UNRESOLVED','TARGET_ONLY','SNAPSHOT_ONLY'],[r[1] for r in rows])
        self.assertEqual(['LOGICAL_REPLICATION','APPEND_FEED'],rows[0][2:4])


class ScopeGate(unittest.TestCase):
    def test_version_coverage_and_dependencies(self):
        from native_scope import reconcile
        from release import sha
        from pathlib import Path
        basis=Path(__file__)
        common=dict(operations=['INSERT','DELETE'],capabilities=['INCREMENTAL'])
        routes={('A','SOURCE','old'):dict(common,mechanism='APPEND_FEED',verification='VERIFIED'),
                ('A','SOURCE','new'):dict(common,mechanism='TRANSACTION_LOG',verification='VERIFIED')}
        scope=dict(product='A',version='1',topology='single')
        record=dict(scope,**common,decision='FEASIBLE',routeId='new',basis=str(basis),sha256=sha(basis))
        task=dict(scope,task='job',activeRoute='new')
        manifest=dict(artifactSha256='artifact',scopes=[record],completeTaskInventory=True,tasks=[task])
        evidence=dict(version='2',topology='single',missing=[])
        matrix=[dict(product='A',role='SOURCE',routeId='new',scopes=[evidence])]
        def check():
            return reconcile(routes,manifest,'artifact',matrix)['blockers']
        self.assertIn('A/1/single/NATIVE_COVERAGE',check())
        self.assertIn('A/2/single/MISSING_LIVE_SCOPE',check())
        evidence['version']='1'
        record['decision']='UNAVAILABLE'
        self.assertIn('A/1/single/CONFLICTING_LIVE_EVIDENCE',check())
        self.assertIn('job/CONFLICTING_ACTIVE_ROUTE',check())
        record['decision']='FEASIBLE'
        self.assertEqual([],check())
        self.assertTrue(reconcile(routes,manifest,'artifact',matrix)['nativeCoverageComplete'])
        manifest['scopes'].append(dict(record,version='2',decision='UNKNOWN'))
        mixed=reconcile(routes,manifest,'artifact',matrix)
        self.assertFalse(mixed['nativeCoverageComplete'])
        self.assertEqual([],mixed['verifiedProducts'])
        self.assertEqual(1,mixed['unknownScopes'])
        manifest['scopes'].pop()
        routes['A','SOURCE','new']['verification']='PARTIALLY_VERIFIED'
        result=reconcile(routes,manifest,'artifact',matrix)
        self.assertEqual((1,0),(result['liveCompleteScopes'],result['coveredScopes']))
        self.assertEqual(['A/1/single/DECLARATION'],result['blockers'])
        routes['A','SOURCE','new']['verification']='VERIFIED'
        task['activeRoute']='old'
        self.assertIn('job/COOPERATIVE_DEPENDENCY',check())
        task['version']='2'
        self.assertIn('job/INSPECT_CHECKPOINT',check())
        routes['A','SOURCE','new']['operations']=['INSERT']
        self.assertIn('A/1/single/NATIVE_COVERAGE',check())
        record['sha256']='incorrect'
        with self.assertRaises(ValueError):
            check()
        manifest['scopes']=[]
        self.assertIn('A/NO_SCOPE',check())

    def test_rebase_requires_fresh_destination_and_exact_scope(self):
        from native_scope import reconcile
        from release import sha
        from pathlib import Path
        basis=Path(__file__)
        common=dict(operations=['INSERT','DELETE'],capabilities=['INCREMENTAL','SNAPSHOT_AND_INCREMENTAL'])
        routes={('A','SOURCE','old'):dict(common,mechanism='APPEND_FEED',verification='VERIFIED'),
                ('A','SOURCE','new'):dict(common,mechanism='TRANSACTION_LOG',verification='VERIFIED',
                                          requirements=['PRIMARY_KEY'],handoff='ONLINE')}
        scope=dict(product='A',version='1',topology='single')
        record=dict(scope,**common,decision='FEASIBLE',routeId='new',basis=str(basis),sha256=sha(basis))
        task=dict(scope,task='job',activeRoute='old',newTargetEmpty=True,newJournalEmpty=True,
                  confirmedRequirements=['PRIMARY_KEY'],credential='private')
        evidence=dict(version='1',topology='single',missing=[])
        matrix=[dict(product='A',role='SOURCE',routeId='new',scopes=[evidence])]
        def check(**fields):
            manifest=dict(artifactSha256='artifact',scopes=[record],completeTaskInventory=True,tasks=[dict(task,**fields)])
            result=reconcile(routes,manifest,'artifact',matrix)
            self.assertIn('job/COOPERATIVE_DEPENDENCY',result['blockers'])
            self.assertNotIn('private',str(result))
            return result['migrations'][0]
        self.assertEqual(check()['sourcePatch'],{'captureRouteId':'new'})
        for fields in [dict(newTargetEmpty=False),dict(newJournalEmpty=False),dict(snapshotOnly=True),
                       dict(confirmedRequirements=[])]:
            self.assertEqual(check(**fields)['action'],'HOLD')
        evidence['version']='2'
        self.assertEqual(check()['reason'],'NO_VERIFIED_REPLACEMENT')
        evidence['version']='1'
        routes['A','SOURCE','old']['operations']=['INSERT','DELETE','DDL']
        self.assertEqual(check()['reason'],'LOSS_OF_SEMANTICS')

class WorkspaceGate(unittest.TestCase):
    def test_missing_partial_and_failed_batches_block_release(self):
        from release_gate import workspace
        from unittest.mock import patch
        from subprocess import CompletedProcess
        self.assertEqual(workspace('app',[]),['WORKSPACE_BATCH_REQUIRED'])
        with patch('release_gate.subprocess.run') as run:
            run.return_value=CompletedProcess([],1,'product,action,state\nA,approve,READ_ONLY\nB,query,SIMULATED\n')
            self.assertEqual(workspace('app',['batch']),
                             ['WORKSPACE/A/approve','WORKSPACE/B/query','WORKSPACE_AUDIT_BLOCKED'])
            run.return_value=CompletedProcess([],1,'')
            with self.assertRaises(ValueError):
                workspace('app',['batch'])
