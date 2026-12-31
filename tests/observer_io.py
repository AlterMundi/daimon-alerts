"""Safe DMK journal projection, explicit resolution and independent observer faults."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import unittest
import tempfile
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts')); sys.path.insert(0,str(ROOT/'tests'))
from http_contract import Contract
from observer import Observer,adopt_capture

DMK=Path(os.environ.get('ALERTS_TEST_DMK_SOURCE','/home/debian/Projects/daimon-memory-kit'))

class ObserverHTTP(unittest.TestCase):
    setUp=Contract.setUp
    start=Contract.start
    tearDown=Contract.tearDown
    call=Contract.call
    pending=Contract.pending
    def test_daily_cadence_change_preserves_projection_revisions(self):
        from capture_supervisor import atomic
        token=self.directory/'cadence-token'
        token.write_text(self.tokens['producer']);token.chmod(0o600)
        cfg=dict(base_url=self.base,token_file=str(token),state_dir=str(self.directory/'cadence'),
                 dmk_source=str(DMK),producer_id='fictional-dmk',observer_id='fictional-observer',
                 receiving_scope='fictional-human',resource_ref='fictional-worker',
                 inbox=str(self.directory/'inbox.sqlite'),inbox_binding={'subject':'fictional'},
                 worker_state_dir=str(self.directory/'worker'),worker_unit='fixture.service',
                 worker_mode='oneshot',worker_daily_utc='00:00',worker_cadence_grace_seconds=300,
                 source_freshness_seconds=60,stalled_seconds=10)
        updated=dict(cfg,worker_daily_utc='11:00')
        old=Observer(cfg)
        sentinel=dict(state='retained')
        try:
            with old.db:
                old.db.execute("INSERT INTO projections VALUES ('existing',7,'{}',1)")
            atomic(old.state/'source-incident.json',sentinel)
            with self.assertRaises(ValueError):
                old.change_worker_cadence(dict(updated,receiving_scope='foreign'))
            self.assertEqual(old.change_worker_cadence(updated)['daily_utc'],'11:00')
        finally:
            old.db.close();old.lock.close()
        new=Observer(updated)
        try:
            self.assertEqual(new.db.execute('SELECT * FROM projections').fetchone(),('existing',7,'{}',1))
            self.assertEqual(json.loads((new.state/'source-incident.json').read_text()),sentinel)
            self.assertEqual(new.change_worker_cadence(cfg)['daily_utc'],'00:00')
        finally:
            new.db.close();new.lock.close()

    def test_capture_gap_independent_of_inbox_and_explicit_resolution(self):
        self.process.terminate();self.process.communicate()
        self.config['actors'][0]['grants'].append('observe');self.config['actors'][0]['producers'].append('fictional-observer')
        self.path.write_text(json.dumps(self.config));self.start()
        token=self.directory/'token';token.write_text(self.tokens['producer']);token.chmod(0o600)
        sys.path.insert(0,str(DMK/'scripts'))
        from capture_inbox import Inbox
        from provider_status import Alerts
        from capture_supervisor import begin,finish,directory,atomic,resolve
        digest='a'*64;capture=directory(self.directory/'capture-health')
        failed_path,failed=begin(capture,digest,1)
        failed.update(state='failed',reason='hook_timeout',source_ref='b'*64,event='Stop');finish(failed_path,failed)
        inbox=Inbox(self.directory/'inbox.sqlite',{'subject':'fictional'});Alerts(inbox)
        worker=self.directory/'worker';worker.mkdir();(worker/'worker-status.json').write_text(json.dumps(dict(schema='dmk.worker-status/v1',updated_ns=time.time_ns(),state='idle',phases={'capture':dict(state='idle')})))
        cfg=dict(base_url=self.base,token_file=str(token),state_dir=str(self.directory/'observer'),dmk_source=str(DMK),producer_id='fictional-dmk',observer_id='fictional-observer',receiving_scope='fictional-human',resource_ref='fictional-worker',inbox=str(inbox.path),inbox_binding={'subject':'fictional'},worker_state_dir=str(worker),source_freshness_seconds=60,stalled_seconds=1,capture_state_dir=str(capture),capture_binding_sha256=digest)
        prior={k:v for k,v in cfg.items() if k not in ('capture_state_dir','capture_binding_sha256')}
        prior['state_dir']=str(self.directory/'prior-observer')
        old=Observer(prior)
        from capture_supervisor import safe_projection
        old.project(safe_projection(capture,digest)['items'][0])
        old_binding=old.db.execute('SELECT value FROM binding').fetchone()[0]
        try:
            with self.assertRaises(BlockingIOError):adopt_capture(cfg,prior)
        finally:old.db.close();old.lock.close()
        self.assertFalse(Path(cfg['state_dir']).exists())
        adoption=adopt_capture(cfg,prior);self.assertEqual(adoption['retained_projections'],1)
        check=sqlite3.connect(Path(prior['state_dir'])/'projection.sqlite')
        self.assertEqual(check.execute('SELECT value FROM binding').fetchone()[0],old_binding);check.close()
        observer=Observer(cfg)
        try:
            observer.tick();items=self.call('GET','/v1/incidents')[1]['items'];self.assertEqual(len(items),1)
            p=items[0]['projection'];self.assertEqual(p['phase'],'capture');self.assertFalse(p['work_preserved'])
            observer.tick();self.assertEqual(len(self.pending()),1)
            recovered_path,recovered=begin(capture,digest,1)
            recovered.update(state='complete',source_ref='b'*64,event='Stop',updated_ns=time.time_ns());atomic(recovered_path,recovered)
            resolve(capture,failed['attempt_id'],recovered['attempt_id']);observer.tick()
            resolved=self.call('GET','/v1/incidents')[1]['items'][0]['projection']
            self.assertEqual(resolved['incident_id'],p['incident_id']);self.assertEqual(resolved['processing_state'],'resolved');self.assertEqual(resolved['revision'],2)
            self.assertEqual(len(self.pending()),2)
            excluded_path,excluded=begin(capture,digest,1)
            excluded.update(state='failed',reason='hook_timeout',source_ref='c'*64,event='Stop');finish(excluded_path,excluded)
            observer.tick()
            skipped_path,skipped=begin(capture,digest,1)
            skipped.update(state='skipped',source_ref='c'*64,event='Stop',exclusion_reason='session_precedes_selected_boundary',updated_ns=time.time_ns());atomic(skipped_path,skipped)
            resolve(capture,excluded['attempt_id'],skipped['attempt_id'],excluded=True);observer.tick()
            excluded_id='capture-'+excluded['attempt_id']
            result=next(x['projection'] for x in self.call('GET','/v1/incidents')[1]['items'] if x['projection']['incident_id']==excluded_id)
            self.assertEqual(result['processing_state'],'resolved');self.assertFalse(result['work_preserved'])
            self.assertEqual(result['revision'],2);self.assertIn('excluded',result['summary'])
            self.assertEqual(len(self.pending()),4)
            observer.db.close();observer.lock.close();observer=Observer(cfg);observer.tick()
            self.assertEqual(len(self.pending()),4)
        finally:observer.db.close();observer.lock.close()
    def test_first_receipt_and_outbox_are_not_fabricated(self):
        self.process.terminate(); self.process.communicate()
        self.config['actors'][0]['grants'].append('observe')
        self.config['actors'][0]['producers'].append('fictional-observer')
        self.path.write_text(json.dumps(self.config)); self.start()
        token=self.directory/'producer-token'; token.write_text(self.tokens['producer']); token.chmod(0o600)
        sys.path.insert(0,str(DMK/'scripts'))
        from capture_inbox import Inbox
        inbox=Inbox(self.directory/'capture.sqlite',{'subject':'fictional'})
        before=inbox.path.read_bytes()
        config=dict(base_url=self.base,token_file=str(token),state_dir=str(self.directory/'observer'),dmk_source=str(DMK),producer_id='fictional-dmk',observer_id='fictional-observer',receiving_scope='fictional-human',resource_ref='fictional-worker',inbox=str(inbox.path),inbox_binding={'subject':'fictional'},worker_state_dir=str(self.directory/'not-started'),source_freshness_seconds=10,stalled_seconds=1)
        observer=Observer(config)
        try:
            result=observer.tick()
            self.assertEqual(result['observation_kind'],'unobserved')
            self.assertIsNone(result['source_at'])
            self.assertEqual(result['service_state'],'available')
            incident=self.call('GET','/v1/incidents')[1]['items'][0]['projection']
            self.assertIn('not started or unobserved',incident['summary'])
            observer.tick(); self.assertEqual(len(self.pending()),1)
            self.assertEqual(inbox.path.read_bytes(),before)
            self.assertFalse(Path(config['worker_state_dir']).exists())
            self.assertTrue(observer.retire()['retired']);observer.retire()
            retired=self.call('GET','/v1/incidents')[1]['items'][0]['projection']
            self.assertEqual(retired['incident_id'],incident['incident_id'])
            self.assertEqual(retired['processing_state'],'resolved');self.assertIn('retired',retired['summary'])
            self.assertEqual(len(self.pending()),2)
            self.assertEqual(self.call('GET','/v1/status')[1]['state'],'unobserved')
            with self.assertRaises(ValueError):observer.tick()
            self.assertEqual(inbox.path.read_bytes(),before);self.assertFalse(Path(config['worker_state_dir']).exists())
        finally:
            observer.db.close(); observer.lock.close()
    def test_safe_source_and_observer_faults(self):
        self.process.terminate(); self.process.communicate()
        producer=self.config['actors'][0]; producer['grants'].append('observe'); producer['producers'].append('fictional-observer')
        self.path.write_text(json.dumps(self.config)); self.start()
        token=self.directory/'producer-token'; token.write_text(self.tokens['producer']); token.chmod(0o600)
        state=self.directory/'worker'; state.mkdir()
        worker=state/'worker-status.json'; worker.write_text(json.dumps(dict(schema='dmk.worker-status/v1',updated_ns=time.time_ns(),state='pending',phases={'capture':dict(state='complete')})))
        sys.path.insert(0,str(DMK/'scripts'))
        from capture_inbox import Inbox
        from provider_status import Alerts,ProviderProblem
        inbox=Inbox(self.directory/'capture.sqlite',{'subject':'fictional'})
        inbox.observe('fictional-source',{},b'PRIVATE source must stay intact')
        alerts=Alerts(inbox); alerts.report('fictional-operation','index',ProviderProblem('fixture-provider','dispatch-1',{'code':'payment_required'}))
        config=dict(base_url=self.base,token_file=str(token),state_dir=str(self.directory/'observer'),dmk_source=str(DMK),producer_id='fictional-dmk',observer_id='fictional-observer',receiving_scope='fictional-human',resource_ref='fictional-worker',inbox=str(inbox.path),inbox_binding={'subject':'fictional'},worker_state_dir=str(state),source_freshness_seconds=10,stalled_seconds=1)
        observer=Observer(config)
        first=observer.tick(); self.assertEqual(first['service_state'],'available')
        projection=self.call('GET','/v1/incidents')[1]['items'][0]['projection']
        self.assertEqual(projection['problem_code'],'payment_required'); self.assertEqual(len(self.pending()),1)
        self.assertNotIn('PRIVATE',json.dumps(projection)); self.assertEqual(alerts.status()['alerts'][0]['delivery'],'pending')
        with inbox.connect() as con: self.assertEqual(con.execute('SELECT delta FROM revisions').fetchone()[0],b'PRIVATE source must stay intact')
        observer.tick(); self.assertEqual(len(self.pending()),1)
        # Explicit producer recovery; the observer itself never invokes it.
        alerts.resolve('fictional-operation'); observer.tick()
        self.assertEqual(self.call('GET','/v1/incidents')[1]['items'][0]['projection']['processing_state'],'resolved')
        self.assertEqual(len(self.pending()),2)
        worker.write_text(json.dumps(dict(schema='dmk.worker-status/v1',updated_ns=time.time_ns()-3_000_000_000,state='running',phases={})))
        self.assertEqual(observer.tick()['source_state'],'worker_stalled')
        self.assertEqual(len(self.pending()),3)
        observer.tick(); self.assertEqual(len(self.pending()),3)
        worker.write_text('unreadable private error'); self.assertEqual(observer.tick()['source_state'],'observation_unreadable')
        self.process.terminate(); self.process.communicate()
        self.assertEqual(observer.tick()['service_state'],'unavailable')
        observed=json.loads((Path(config['state_dir'])/'status.json').read_text()); self.assertEqual(observed['service_state'],'unavailable')
        observer.db.close(); observer.lock.close()
        self.start(); restored=Observer(config); self.assertEqual(restored.tick()['service_state'],'available')
        restored.db.close(); restored.lock.close()

class FiniteSupervision(unittest.TestCase):
    def test_missing_receipt_launch_failure_and_daily_cadence(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=Observer.__new__(Observer)
            observer.state=Path(directory)
            observer.config=dict(worker_state_dir=directory,worker_unit='dmk-memory-worker.service',
                worker_mode='oneshot',source_freshness_seconds=90000,stalled_seconds=1800,
                worker_daily_utc='00:00',worker_cadence_grace_seconds=2400)
            def result(**changes):
                values=dict(LoadState='loaded',Type='oneshot',ActiveState='inactive',Result='success',ExecMainCode='0',ExecMainStatus='0')
                values.update(changes)
                return subprocess.CompletedProcess([],0,'\n'.join(f'{k}={v}' for k,v in values.items()),'')
            with patch('observer.subprocess.run',return_value=result()):
                self.assertEqual(observer.source_state(),('observation_unreadable',None))
                self.assertEqual(observer.observation_kind,'unobserved')
            with patch('observer.subprocess.run',return_value=result(ActiveState='failed',Result='exit-code',ExecMainStatus='1')):
                self.assertEqual(observer.source_state(),('worker_stopped',None))
                self.assertEqual(observer.observation_kind,'launch_failure')
            # An updated receipt cannot hide a missing invocation for today's cadence.
            midnight=int(time.time())//86400*86400; now=midnight+3600
            path=Path(directory)/'worker-status.json'
            def write(start):
                path.write_text(json.dumps(dict(schema='dmk.worker-status/v1',state='idle',phases={'capture':dict(state='idle')},
                    updated_ns=now*1_000_000_000,started_ns=start*1_000_000_000)))
            with patch('observer.subprocess.run',return_value=result()), patch('observer.time.time',return_value=now), patch('observer.time.time_ns',return_value=now*1_000_000_000):
                write(midnight-3600)
                self.assertEqual(observer.source_state()[0],'observation_stale')
                self.assertEqual(observer.observation_kind,'missed_invocation')
                write(midnight+10)
                self.assertEqual(observer.source_state()[0],'healthy')
            # During the grace window, yesterday's selected invocation suffices.
            write(midnight-3600)
            with patch('observer.subprocess.run',return_value=result()), patch('observer.time.time',return_value=midnight+1200), patch('observer.time.time_ns',return_value=(midnight+1200)*1_000_000_000):
                path.write_text(json.dumps(dict(schema='dmk.worker-status/v1',state='idle',phases={'capture':dict(state='idle')},updated_ns=(midnight+1200)*1_000_000_000,started_ns=(midnight-3600)*1_000_000_000)))
                self.assertEqual(observer.source_state()[0],'healthy')

    def test_completed_pending_failed_and_overdue(self):
        with tempfile.TemporaryDirectory() as directory:
            worker=Path(directory)/'worker-status.json'
            observer=Observer.__new__(Observer)
            observer.state=Path(directory)
            observer.config=dict(worker_state_dir=directory,worker_unit='dmk-memory-worker.service',
                                 worker_mode='oneshot',worker_systemd_scope='system',
                                 source_freshness_seconds=60,stalled_seconds=10)
            def write(state='idle',age=0):
                worker.write_text(json.dumps(dict(schema='dmk.worker-status/v1',phases={'capture':dict(state='complete')},
                    updated_ns=time.time_ns()-age*1_000_000_000,state=state)))
            def observed(**changes):
                values=dict(LoadState='loaded',Type='oneshot',ActiveState='inactive',
                            Result='success',ExecMainCode='1',ExecMainStatus='0')
                values.update(changes)
                return subprocess.CompletedProcess([],0,'\n'.join(f'{k}={v}' for k,v in values.items()),'')
            write()
            with patch('observer.subprocess.run',return_value=observed()) as run:
                self.assertEqual(observer.source_state()[0],'healthy')
                self.assertNotIn('--user',run.call_args.args[0])
                write(age=90)
                self.assertEqual(observer.source_state()[0],'observation_stale')
            write('pending')
            with patch('observer.subprocess.run',return_value=observed(ActiveState='failed',Result='exit-code',ExecMainStatus='2')):
                self.assertEqual(observer.source_state()[0],'healthy')
            for result in (observed(ActiveState='failed',Result='exit-code',ExecMainStatus='1'),
                           observed(ActiveState='failed',Result='signal',ExecMainCode='2',ExecMainStatus='9')):
                with patch('observer.subprocess.run',return_value=result):
                    self.assertEqual(observer.source_state()[0],'worker_stopped')
            with patch('observer.subprocess.run',return_value=observed(ExecMainCode='0')):
                self.assertEqual(observer.source_state()[0],'healthy')
            write('idle')
            with patch('observer.subprocess.run',return_value=observed(ActiveState='failed',Result='exit-code',ExecMainStatus='2')):
                self.assertEqual(observer.source_state()[0],'worker_stopped')
            write('running')
            with patch('observer.subprocess.run',return_value=observed()):
                self.assertEqual(observer.source_state()[0],'worker_stopped')
            write('running',age=20)
            with patch('observer.subprocess.run',return_value=observed(ActiveState='activating')):
                self.assertEqual(observer.source_state()[0],'worker_stalled')
            for result in (observed(Type='simple'),observed(LoadState='not-found'),
                           subprocess.CompletedProcess([],1,'','')):
                with patch('observer.subprocess.run',return_value=result):
                    self.assertEqual(observer.source_state()[0],'observation_unreadable')
            observer.config.update(worker_mode='continuous',worker_systemd_scope='user')
            write()
            with patch('observer.subprocess.run',return_value=observed()) as run:
                self.assertEqual(observer.source_state()[0],'worker_stopped')
                self.assertIn('--user',run.call_args.args[0])

class RetainedPhaseSupervision(unittest.TestCase):
    def test_explicit_budget_correction_preserves_pending_and_refuses_failures(self):
        import hashlib
        from observer import atomic
        with tempfile.TemporaryDirectory() as directory:
            observer=Observer.__new__(Observer);observer.state=Path(directory)
            observer.config=dict(worker_state_dir=directory,source_freshness_seconds=60,stalled_seconds=60)
            worker=observer.state/'worker-status.json'
            def write(reason):
                atomic(worker,dict(schema='dmk.worker-status/v1',updated_ns=time.time_ns(),state='pending',
                    phases={'capture':dict(state='pending',reason_code=reason)}))
                return hashlib.sha256(worker.read_bytes()).hexdigest()
            atomic(observer.state/'blocked-phases.json',['capture'])
            original=dict(incident_id='observation-example',phase='observation',processing_state='open',
                problem_code='worker_stalled',summary='Retained phase failure')
            atomic(observer.state/'source-incident.json',original)
            bad=write('phase_failed')
            with self.assertRaisesRegex(ValueError,'finite-budget'):
                observer.reconcile_budget('capture',bad,'Actual failure must remain open.')
            good=write('navigation_budget_exhausted');retained=worker.read_bytes()
            with self.assertRaisesRegex(ValueError,'changed'):
                observer.reconcile_budget('capture',bad,'Stale observation must be refused.')
            # Ordinary observation does not silently correct the retained diagnosis.
            self.assertEqual(observer.source_state()[0],'worker_stalled')
            calls=[]
            def project(prior):calls.append(dict(prior));return 2
            observer.project=project
            reason='Inspected producer receipts establish old failures recovered; later work is finite navigation.'
            result=observer.reconcile_budget('capture',good,reason)
            self.assertFalse(result['producer_work_completed'])
            self.assertFalse(result['processing_invoked'])
            self.assertEqual(worker.read_bytes(),retained)
            self.assertEqual(observer.source_state()[0],'healthy')
            self.assertEqual(calls[0]['processing_state'],'resolved')
            audit=json.loads(next(observer.state.glob('budget-reconciliation-*.json')).read_text())
            self.assertEqual(audit['incident_before'],original)
            self.assertEqual(observer.reconcile_budget('capture',good,reason),result)
            self.assertEqual(len(calls),1)

    def test_failure_survives_restart_and_only_success_resolves(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=Observer.__new__(Observer)
            observer.state=Path(directory)
            observer.config=dict(worker_state_dir=directory,source_freshness_seconds=60,stalled_seconds=60)
            path=Path(directory)/'worker-status.json'
            def write(state, phases):
                path.write_text(json.dumps(dict(schema='dmk.worker-status/v1',updated_ns=time.time_ns(),state=state,phases=phases)))
            write('pending', {'capture':dict(state='complete'), 'index':dict(state='complete')})
            self.assertEqual(observer.source_state()[0], 'healthy')
            write('pending', {'capture':dict(state='pending',reason_code='navigation_budget_exhausted'), 'index':dict(state='pending',reason_code='waiting_for_capture')})
            self.assertEqual(observer.source_state()[0], 'healthy')
            write('pending', {'capture':dict(state='pending',reason_code='payment_required',alert_id='retained-provider-incident')})
            self.assertEqual(observer.source_state()[0], 'healthy')
            write('pending', {'capture':dict(state='pending',reason_code='phase_failed')})
            self.assertEqual(observer.source_state()[0], 'worker_stalled')
            write('running', {})
            self.assertEqual(observer.source_state()[0], 'worker_stalled')
            restored=Observer.__new__(Observer)
            restored.state=observer.state; restored.config=observer.config
            self.assertEqual(restored.source_state()[0], 'worker_stalled')
            write('pending', {'capture':dict(state='complete'), 'index':dict(state='pending',reason_code='inspect_retained_phase_work')})
            self.assertEqual(restored.source_state()[0], 'worker_stalled')
            write('pending', {'capture':dict(state='complete'), 'index':dict(state='complete')})
            self.assertEqual(restored.source_state()[0], 'healthy')

def systemd(service):
    """A stand-in for `systemctl show`: the service's properties, or a read that fails its own way."""
    def show(command,**_):
        if callable(service): return service(command)
        return subprocess.CompletedProcess(command,0,'\n'.join(f'{k}={v}' for k,v in service.items()),'')
    return show

class WorkerResult(unittest.TestCase):
    """The daily worker as observed on 2026-12-23: a run systemd counted as success (exit 2, work
    remains). A read with a part missing never declares recovery and never hides a confirmed failure."""
    # The run after the install started 04:06:11Z and wrote its receipt at 04:06:22Z; observed at
    # 04:10:00Z. The incident it withdraws was opened at 02:18:08Z (source_at), on the earlier run.
    STARTED=1797998771; UPDATED=1797998782; NOW=1797999000
    clock=NOW
    # `systemctl --user show dmk-memory-worker.service` as printed that day.
    SERVICE=dict(Type='oneshot',SuccessExitStatus='',Result='success',ExecMainCode='1',ExecMainStatus='2',
                 LoadState='loaded',ActiveState='inactive')
    FAILED=dict(SERVICE,Result='exit-code',ExecMainStatus='1',ActiveState='failed')
    UNREADABLE={
        'bus_unreachable':lambda command:subprocess.CompletedProcess(command,1,'','Failed to connect to bus: No medium found'),
        'incomplete_reply':lambda command:subprocess.CompletedProcess(command,0,'LoadState=loaded\nType=oneshot\nActiveState=inactive\n',''),
        'timeout':lambda command:(_ for _ in ()).throw(subprocess.TimeoutExpired(command,2))}
    STOPPED=dict(incident_id='observation-90cf1458bb1341029ec8aac651460eca',operation_id='dmk-observer',
        phase='observation',severity='error',problem_code='worker_stopped',
        summary='Worker observation requires attention: worker stopped.',
        action='Inspect the worker service and retained pending work; recovery is explicit.',
        source_at=1797992288,updated_at=1797992288,processing_state='open',work_preserved=True)
    def observer(self,directory):
        observer=Observer.__new__(Observer)
        observer.state=Path(directory)
        observer.config=dict(observer_id='dmk-observer',worker_state_dir=directory,
            worker_unit='dmk-memory-worker.service',worker_mode='oneshot',worker_systemd_scope='user',
            source_freshness_seconds=90000,stalled_seconds=1800,worker_daily_utc='11:00',
            worker_cadence_grace_seconds=2400)
        self.clock=self.NOW  # each observation is a minute after the previous one
        self.receipt(observer)
        self.published=[]  # every incident projected to the alerts service, as sent
        observer.project=lambda fields:self.published.append(json.loads(json.dumps(fields))) or 1
        return observer
    def receipt(self,observer,readable=True):
        Path(observer.state,'worker-status.json').write_text(json.dumps(dict(schema='dmk.worker-status/v1',
            state='pending',started_ns=self.STARTED*1_000_000_000,updated_ns=(self.clock-1)*1_000_000_000,
            phases={'capture':dict(state='complete'),'index':dict(state='complete'),
                    'organization':dict(state='idle',reason_code='accounts_current')})) if readable else '{not json')
    def observe(self,observer,service=None,now=None):
        now=self.clock if now is None else now
        self.clock=now+60
        with patch('observer.subprocess.run',side_effect=systemd(self.SERVICE if service is None else service)), \
                patch('observer.time.time',return_value=now), patch('observer.time.time_ns',return_value=now*1_000_000_000):
            code,source=observer.source_state()
            code=observer.observation_incident(code,source) or code  # what tick() reports
        return code
    def incident(self,observer):
        path=observer.state/'source-incident.json'
        return json.loads(path.read_text()) if path.exists() else None
    def test_a_run_systemd_counted_as_success_is_healthy_and_the_open_incident_withdraws(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=self.observer(directory)
            from observer import atomic
            atomic(observer.state/'source-incident.json',self.STOPPED)  # as it stood on the host
            self.receipt(observer)
            receipt=json.loads((observer.state/'worker-status.json').read_text())
            receipt.update(state='idle',updated_ns=1797998782616835374)  # the 04:06:22Z receipt, later than 02:18:08Z
            (observer.state/'worker-status.json').write_text(json.dumps(receipt))
            self.assertEqual(self.observe(observer),'healthy')
            incident=self.incident(observer)
            self.assertEqual((incident['incident_id'],incident['processing_state']),(self.STOPPED['incident_id'],'resolved'))
            self.assertEqual(self.published[-1],incident)  # the published incident is resolved too
            self.assertEqual(self.observe(observer),'healthy')  # the next tick changes nothing
            self.assertEqual(self.incident(observer),incident)
    def test_a_run_systemd_did_not_count_as_success_still_stops(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=self.observer(directory)
            for service in (self.FAILED,dict(self.SERVICE,Result='signal',ExecMainCode='2',ExecMainStatus='9',ActiveState='failed'),
                            dict(self.SERVICE,Result='timeout',ActiveState='failed')):
                self.assertEqual(self.observe(observer,service),'worker_stopped')
            # The legacy reading stays: exit 2 that systemd called a failure, with work pending (a later run).
            self.receipt(observer)
            self.assertEqual(self.observe(observer,dict(self.SERVICE,Result='exit-code',ActiveState='failed')),'healthy')
    def test_an_open_stop_meeting_an_unreadable_service_stays_open_and_unchanged(self):
        for name,unreadable in self.UNREADABLE.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as directory:
                observer=self.observer(directory)
                self.assertEqual(self.observe(observer,self.FAILED),'worker_stopped')
                opened=self.incident(observer)
                for _ in range(2):
                    self.assertEqual(self.observe(observer,unreadable),'observation_unreadable')
                    self.assertEqual(self.incident(observer),opened)
                    self.assertEqual(self.published[-1],opened)
                self.assertEqual([p['incident_id'] for p in self.published],[opened['incident_id']]*3)
                self.assertEqual(self.observe(observer),'worker_stopped')  # the receipt predates the failure
                self.assertEqual(self.incident(observer),opened)
                self.receipt(observer)  # a run after it
                self.assertEqual(self.observe(observer),'healthy')  # only a complete healthy read closes it
                self.assertEqual((self.published[-1]['incident_id'],self.published[-1]['processing_state']),
                                 (opened['incident_id'],'resolved'))
    def test_a_confirmed_failure_is_said_while_another_part_is_still_unreadable(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=self.observer(directory)
            self.receipt(observer,readable=False)
            self.assertEqual(self.observe(observer),'observation_unreadable')
            unreadable=self.incident(observer)
            self.assertEqual((unreadable['problem_code'],unreadable['processing_state']),('observation_unreadable','open'))
            # The unit confirms a failed run while the receipt still cannot be read.
            self.assertEqual(self.observe(observer,self.FAILED),'worker_stopped')
            stopped=self.incident(observer)
            self.assertEqual((stopped['problem_code'],stopped['processing_state']),('worker_stopped','open'))
            self.assertEqual(self.published[-1],stopped)  # the published incident tells it
            self.assertEqual(self.published[-2]['incident_id'],unreadable['incident_id'])
            self.assertEqual(self.published[-2]['summary'],'Observation failure replaced by a newer diagnosed state.')
            self.assertEqual(self.observe(observer,self.FAILED),'worker_stopped')
            self.assertEqual(self.incident(observer),stopped)
            for name,service in self.UNREADABLE.items():  # still partial: neither closes nor changes
                self.assertEqual(self.observe(observer,service),'observation_unreadable')
                self.assertEqual(self.incident(observer),stopped)
            self.assertEqual(self.observe(observer),'observation_unreadable')  # good unit, receipt unreadable
            self.assertEqual(self.incident(observer),stopped)
            self.receipt(observer)
            self.assertEqual(self.observe(observer),'healthy')
            self.assertEqual((self.published[-1]['incident_id'],self.published[-1]['processing_state']),
                             (stopped['incident_id'],'resolved'))
    def test_every_combination_of_service_receipt_and_open_incident(self):
        services=dict(good=self.SERVICE,failed=self.FAILED,**self.UNREADABLE)
        unread=dict(self.STOPPED,incident_id='observation-unreadable',problem_code='observation_unreadable',
                    summary='Worker observation requires attention: observation unreadable.')
        from observer import atomic
        for sname,service in services.items():
            for readable in (True,False):
                for prior in (None,self.STOPPED,unread):
                    with self.subTest(service=sname,receipt=readable,prior=prior and prior['problem_code']), \
                            tempfile.TemporaryDirectory() as directory:
                        observer=self.observer(directory)
                        self.receipt(observer,readable)
                        if prior: atomic(observer.state/'source-incident.json',prior)
                        code=self.observe(observer,service)
                        expected=('worker_stopped' if sname=='failed' else
                                  'healthy' if sname=='good' and readable else 'observation_unreadable')
                        self.assertEqual(code,expected)
                        after=self.incident(observer)
                        if expected=='observation_unreadable' and prior:
                            self.assertEqual(after,prior)  # neither closed nor changed
                        elif expected=='observation_unreadable':
                            self.assertEqual((after['problem_code'],after['processing_state']),('observation_unreadable','open'))
                        elif expected=='healthy':
                            self.assertEqual(after and after['processing_state'],prior and 'resolved')
                        else:
                            self.assertEqual((after['problem_code'],after['processing_state']),('worker_stopped','open'))
                            if prior is self.STOPPED: self.assertEqual(after['incident_id'],prior['incident_id'])
                        if after: self.assertEqual(self.published[-1],after)
    def test_a_receipt_of_the_wrong_shape_is_unreadable_and_never_hides_a_confirmed_failure(self):
        from observer import atomic
        good=json.loads(json.dumps(dict(schema='dmk.worker-status/v1',state='pending',
            started_ns=self.STARTED*1_000_000_000,updated_ns=self.UPDATED*1_000_000_000,phases={})))
        shapes=dict(null=None,list=[good],string='worker',phases_list=dict(good,phases=[]),
                    phase_not_object=dict(good,phases={'capture':'complete'}),
                    reason_code_list=dict(good,phases={'capture':dict(state='pending',reason_code=['x'])}),
                    time_string=dict(good,updated_ns=str(self.UPDATED*1_000_000_000)),
                    time_bool=dict(good,updated_ns=True),started_string=dict(good,started_ns='0'),
                    state_number=dict(good,state=1))
        unread=dict(self.STOPPED,incident_id='observation-unreadable',problem_code='observation_unreadable',
                    summary='Worker observation requires attention: observation unreadable.')
        for name,content in shapes.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as directory:
                observer=self.observer(directory)
                Path(directory,'worker-status.json').write_text(json.dumps(content))
                atomic(observer.state/'source-incident.json',unread)
                self.assertEqual(self.observe(observer),'observation_unreadable')  # good unit: unchanged
                self.assertEqual(self.incident(observer),unread)
                self.assertEqual(self.observe(observer,self.FAILED),'worker_stopped')  # failed unit: said
                stopped=self.incident(observer)
                self.assertEqual((stopped['problem_code'],stopped['processing_state']),('worker_stopped','open'))
                self.assertEqual(self.published[-1],stopped)
    def ticking(self,observer,outbox=False):
        """tick() over a stand-in journal (with or without its alert table) and service."""
        import sqlite3
        database=observer.state/'capture.sqlite'
        with sqlite3.connect(database) as con:
            if outbox: con.execute('CREATE TABLE IF NOT EXISTS operational_alerts(id TEXT)')
        observer.inbox=type('Inbox',(),{'connect':lambda self:sqlite3.connect(database)})()
        observer.provider=type('Provider',(),{'safe_projection':lambda self,inbox,after,limit:dict(items=[],next_cursor=None)})()
        calls=[]
        observer.client=type('Client',(),{'call':lambda self,*a:calls.append(a)})()
        observer.embedding_incident=lambda:None
        observer.config.update(receiving_scope='fictional-human')
        def tick(service):
            now=self.clock; self.clock+=60
            with patch('observer.subprocess.run',side_effect=systemd(service)), \
                    patch('observer.time.time',return_value=now), patch('observer.time.time_ns',return_value=now*1_000_000_000):
                return observer.tick()
        return tick,calls
    def valid(self,**changes):
        """A receipt that reads healthy with a recovered unit: each test changes one thing."""
        value=dict(schema='dmk.worker-status/v1',state='idle',started_ns=self.STARTED*1_000_000_000,
                   updated_ns=(self.clock-1)*1_000_000_000,
                   phases={'capture':dict(state='idle'),'organization':dict(state='idle',reason_code='accounts_current'),
                           'index':dict(state='complete')})
        value.update(changes)
        return value
    def write(self,observer,value):
        Path(observer.state,'worker-status.json').write_text(json.dumps(value))
    def test_the_base_receipt_is_healthy_and_every_mutation_is_unreadable_and_keeps_the_incident(self):
        """Through tick(): a failed unit opens worker_stopped; the recovered unit with the base receipt
        changed in one field is unreadable and the incident stays open; the base itself closes it."""
        def without(key): return {k:v for k,v in self.valid().items() if k!=key}
        def phase(**c): return self.valid(phases=dict(self.valid()['phases'],capture=c))
        bad=dict(capture_state_empty=phase(state=''),capture_state_failed=phase(state='failed'),
                 capture_state_missing=phase(reason_code='x'),capture_state_null=phase(state=None),
                 capture_state_number=phase(state=1),capture_reason_list=phase(state='idle',reason_code=['x']),
                 capture_alert_number=phase(state='pending',alert_id=7),unknown_phase=self.valid(phases={'backup':dict(state='idle')}),
                 receipt_state_complete=self.valid(state='complete'),receipt_state_empty=self.valid(state=''),
                 receipt_state_missing=without('state'),receipt_state_list=self.valid(state=['idle']),
                 phases_missing=without('phases'),phases_null=self.valid(phases=None),phases_list=self.valid(phases=[]),
                 phases_empty_idle=self.valid(phases={}),phases_empty_pending=self.valid(state='pending',phases={}),
                 started_missing_with_daily_check=without('started_ns'),started_string=self.valid(started_ns='0'),
                 started_future=self.valid(started_ns=(self.NOW+3600)*1_000_000_000),
                 updated_missing=without('updated_ns'),updated_bool=self.valid(updated_ns=True),
                 updated_future=self.valid(updated_ns=(self.NOW+3600)*1_000_000_000),schema_missing=without('schema'),
                 null=None,list=[self.valid()],string='worker')
        for name,content in bad.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as directory:
                observer=self.observer(directory)
                self.write(observer,content)
                tick,_=self.ticking(observer,outbox=True)
                self.assertEqual(tick(self.FAILED)['source_state'],'worker_stopped')
                opened=self.incident(observer)
                self.assertEqual((opened['problem_code'],opened['processing_state']),('worker_stopped','open'))
                for _ in range(2):
                    self.assertEqual(tick(self.SERVICE)['source_state'],'observation_unreadable')
                    self.assertEqual(self.incident(observer),opened)
                    self.assertEqual(self.published[-1],opened)
                self.assertFalse((observer.state/'blocked-phases.json').exists())
                self.write(observer,self.valid())
                self.assertEqual(tick(self.SERVICE)['source_state'],'healthy')
                self.assertEqual(self.incident(observer)['processing_state'],'resolved')
        with tempfile.TemporaryDirectory() as directory:  # optional fields may be absent or null
            observer=self.observer(directory)
            self.write(observer,self.valid(phases={'capture':dict(state='complete',reason_code=None,alert_id=None)}))
            self.assertEqual(self.ticking(observer,outbox=True)[0](self.SERVICE)['source_state'],'healthy')
            observer.config.pop('worker_daily_utc')
            self.write(observer,without('started_ns'))  # without the daily check started_ns is optional
            self.assertEqual(self.ticking(observer,outbox=True)[0](self.SERVICE)['source_state'],'healthy')
    def test_an_incomplete_read_erases_no_evidence_and_a_run_in_progress_closes_nothing(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=self.observer(directory)
            tick,_=self.ticking(observer,outbox=True)
            blocked=observer.state/'blocked-phases.json'
            active=dict(self.SERVICE,ActiveState='active')
            # A retained phase failure opens worker_stalled.
            self.write(observer,self.valid(state='pending',phases=dict(self.valid()['phases'],
                capture=dict(state='pending',reason_code='phase_failed'))))
            self.assertEqual(tick(self.SERVICE)['source_state'],'worker_stalled')
            opened=self.incident(observer)
            self.assertEqual(json.loads(blocked.read_text()),['capture'])
            # Capture complete but no started_ns while the daily check is set: unreadable, nothing erased.
            receipt=self.valid(); receipt.pop('started_ns'); self.write(observer,receipt)
            self.assertEqual(tick(self.SERVICE)['source_state'],'observation_unreadable')
            self.assertEqual(json.loads(blocked.read_text()),['capture'])
            self.assertEqual(self.incident(observer),opened)
            # The next run starts (no phase yet): still stalled on the retained phase.
            self.write(observer,self.valid(state='running',phases={}))
            self.assertEqual(tick(active)['source_state'],'worker_stalled')
            self.assertEqual(self.incident(observer),opened)
            # Capture finishes within the run: the phase is released, but a run in progress closes nothing.
            self.write(observer,self.valid(state='running',phases={'capture':dict(state='complete')}))
            self.assertEqual(tick(active)['source_state'],'worker_stalled')
            self.assertEqual(json.loads(blocked.read_text()),[])
            self.assertEqual(self.incident(observer),opened)
            # The finished run closes it.
            self.write(observer,self.valid())
            self.assertEqual(tick(self.SERVICE)['source_state'],'healthy')
            self.assertEqual((self.published[-1]['incident_id'],self.published[-1]['processing_state']),
                             (opened['incident_id'],'resolved'))
    def test_a_stopped_worker_stays_stopped_while_the_next_run_is_in_progress(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=self.observer(directory)
            tick,calls=self.ticking(observer,outbox=True)
            self.write(observer,self.valid(state='pending'))
            self.assertEqual(tick(self.FAILED)['source_state'],'worker_stopped')
            opened=self.incident(observer)
            active=dict(self.SERVICE,ActiveState='active')
            for receipt in (self.valid(state='pending'),  # the new run has not written its first checkpoint
                            self.valid(state='running',phases={}),
                            self.valid(state='running',phases={'capture':dict(state='complete')})):
                self.write(observer,receipt)
                self.assertEqual(tick(active)['source_state'],'worker_stopped')  # what stays open is said
                self.assertEqual(self.incident(observer),opened)
                self.assertEqual(calls[-1][2]['source_state'],'worker_stopped')
            self.write(observer,self.valid())
            self.assertEqual(tick(self.SERVICE)['source_state'],'healthy')
            self.assertEqual(self.incident(observer)['processing_state'],'resolved')
    def test_a_receipt_written_before_the_failure_never_closes_the_incident(self):
        """Rule without exception: only a finished valid reading whose updated_ns is later than the
        incident's opening (or its last confirmation by a unit failure) closes it."""
        continuous=dict(LoadState='loaded',Type='simple',ActiveState='failed',Result='exit-code',ExecMainCode='1',ExecMainStatus='1')
        for mode,failed,recovered in (('oneshot',self.FAILED,self.SERVICE),
                                      ('continuous',continuous,dict(continuous,ActiveState='activating',Result='success',ExecMainStatus='0'))):
            with self.subTest(mode), tempfile.TemporaryDirectory() as directory:
                observer=self.observer(directory)
                observer.config['worker_mode']=mode
                tick,calls=self.ticking(observer,outbox=True)
                self.write(observer,self.valid())  # written before the failure, then left untouched
                self.assertEqual(tick(failed)['source_state'],'worker_stopped')
                opened=self.incident(observer)
                for _ in range(2):
                    self.assertEqual(tick(recovered)['source_state'],'worker_stopped')
                    self.assertEqual(self.incident(observer),opened)
                    self.assertEqual(self.published[-1],opened)
                self.write(observer,self.valid())  # a run after the failure
                self.assertEqual(tick(recovered)['source_state'],'healthy')
                self.assertEqual((self.incident(observer)['incident_id'],self.incident(observer)['processing_state']),
                                 (opened['incident_id'],'resolved'))
    def test_an_incident_without_a_usable_opening_closes_on_a_finished_healthy_reading(self):
        from observer import atomic
        for name,older in (('missing',{k:v for k,v in self.STOPPED.items() if k!='source_at'}),
                           ('null',dict(self.STOPPED,source_at=None)),('string',dict(self.STOPPED,source_at='x'))):
            with self.subTest(name), tempfile.TemporaryDirectory() as directory:
                observer=self.observer(directory)
                tick,_=self.ticking(observer,outbox=True)
                atomic(observer.state/'source-incident.json',older)
                self.write(observer,self.valid(state='running',phases={}))  # a run in progress: still open
                self.assertEqual(tick(dict(self.SERVICE,ActiveState='active'))['source_state'],'worker_stopped')
                self.write(observer,self.valid())  # as main does: a finished healthy reading closes it
                self.assertEqual(tick(self.SERVICE)['source_state'],'healthy')
                self.assertEqual(self.incident(observer)['processing_state'],'resolved')
                self.assertEqual(sorted(p.name for p in observer.state.iterdir() if p.name.endswith('.json')),
                                 ['source-incident.json','status.json','worker-status.json'])
    def test_no_auxiliary_file_stops_a_confirmed_failure_from_being_published(self):
        """blocked-phases.json missing, corrupt, null, of the wrong shape or unwritable: tick() completes
        and a confirmed failure is published (and a healthy unit reads unreadable, never healthy)."""
        import os
        for name in ('missing','corrupt','null','object','list_of_numbers','unwritable'):
            with self.subTest(name), tempfile.TemporaryDirectory() as directory:
                observer=self.observer(directory)
                tick,_=self.ticking(observer,outbox=True)
                blocked=observer.state/'blocked-phases.json'
                self.write(observer,self.valid(state='pending',phases=dict(self.valid()['phases'],
                    capture=dict(state='pending',reason_code='phase_failed'))))
                content={'corrupt':'[not json','null':'null','object':'{}','list_of_numbers':'[1]'}.get(name)
                if content is not None: blocked.write_text(content)
                if name=='unwritable': blocked.mkdir()  # cannot be replaced by a file
                self.assertEqual(tick(self.FAILED)['source_state'],'worker_stopped')
                self.assertEqual(self.published[-1]['problem_code'],'worker_stopped')
                if name!='missing':
                    self.assertIn(tick(self.SERVICE)['source_state'],('observation_unreadable','worker_stopped'))
                    self.assertEqual(self.incident(observer)['processing_state'],'open')
                if name=='unwritable': os.rmdir(blocked)
    def test_a_receipt_with_hundreds_of_set_aside_batches_is_read(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=self.observer(directory)
            tick,_=self.ticking(observer,outbox=True)
            aside=[dict(sequence=n,state='set_aside',reason='requested') for n in range(1,301)]
            receipt=self.valid(set_aside=aside)
            self.assertGreater(len(json.dumps(receipt)),16384)
            self.write(observer,receipt)
            self.assertEqual(tick(self.SERVICE)['source_state'],'healthy')
            self.write(observer,self.valid(padding='x'*(1<<20)))
            self.assertEqual(tick(self.SERVICE)['source_state'],'observation_unreadable')
    def test_an_outbox_not_yet_created_never_hides_a_confirmed_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=self.observer(directory)
            tick,calls=self.ticking(observer)
            self.assertEqual(tick(self.FAILED)['source_state'],'worker_stopped')
            self.assertEqual(self.published[-1]['problem_code'],'worker_stopped')
            self.assertEqual(calls[-1][2]['source_state'],'worker_stopped')
            # A healthy worker with no outbox yet is still unreadable, and the open stop stays as it is.
            opened=self.incident(observer)
            self.assertEqual(tick(self.SERVICE)['source_state'],'observation_unreadable')
            self.assertEqual(self.incident(observer),opened)
    def test_a_stopped_run_that_also_missed_the_daily_start_says_both(self):
        with tempfile.TemporaryDirectory() as directory:
            observer=self.observer(directory)
            # 2026-12-24 11:59:59Z: no run started at that day's 11:00Z.
            code=self.observe(observer,self.FAILED,now=self.NOW+86400+8*3600+40*60)
            self.assertEqual((code,observer.observation_kind),('observation_stale','missed_invocation_after_stop'))
            summary=self.incident(observer)['summary']
            self.assertIn('No DMK worker run started at the expected daily time',summary)
            self.assertIn('the last run stopped without finishing',summary)

if __name__=='__main__': unittest.main(defaultTest=['FiniteSupervision','ObserverHTTP','RetainedPhaseSupervision','WorkerResult'],verbosity=2)
