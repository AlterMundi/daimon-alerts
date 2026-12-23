"""Deterministic safe projection observer. Never invokes HMK processing or delivery."""
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import importlib
import json
import os
import re
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from client import Client, Unavailable, private_text

CODES={'payment_required','quota_exhausted','authentication_failed','access_denied','rate_limited','service_unavailable','timeout','transport_error','invalid_request','response_incomplete','dispatch_unresolved','provider_error'}
PHASES={'capture','selection','organization','consolidation','index'}
ACTIONS={
    'worker_stopped':'Inspect the worker service and retained pending work; recovery is explicit.',
    'worker_stalled':'Inspect the retained worker dispatch before explicit recovery.',
    'observation_stale':'Restore the safe source observation route; processing state remains unknown.',
    'observation_unreadable':'Repair the safe observation route; preserve source journals.',
}

# The worker receipt (worker-status.json), read by one pure function. Domains are DMK's writer's:
# the receipt state is 'running' (memory_worker.run's first checkpoint, memory_runtime's backup
# step), then 'idle' or 'pending' (the end of memory_worker.run); a phase state is 'idle',
# 'complete', 'pending' or 'deferred' (memory_worker.run's phase receipts, from
# portable_producer.process_once, maintain_index_once and account_reconciliation.process_once).
RECEIPT_MAX_BYTES=1<<20  # ample: a receipt lists set-aside batches (hundreds are legitimate)
RECEIPT_STATES={'running','idle','pending'}
PHASE_STATES={'idle','complete','pending','deferred'}
PHASE_NAMES={'capture','organization','index'}
def read_receipt(raw,config,now_ns):
    """The raw receipt and the configuration give a complete valid reading, or None (unreadable).
    Pure: nothing is written or decided here, and the caller writes and decides nothing before.
    Required: schema; updated_ns (an integer, not after now + 60 s); state in RECEIPT_STATES;
    phases, an object of PHASE_NAMES, each an object with state in PHASE_STATES and optional
    reason_code and alert_id (text or null); started_ns when worker_daily_utc is configured
    (otherwise optional, an integer when present). No phase at all only while running: the
    worker's first checkpoint is the only write without one."""
    def integer(value): return type(value) is int and 0<=value<=now_ns+60_000_000_000
    def member(value,domain): return isinstance(value,str) and value in domain
    try:
        if len(raw)>RECEIPT_MAX_BYTES: return None
        worker=json.loads(raw)
    except (ValueError,RecursionError): return None
    if (not isinstance(worker,dict) or worker.get('schema')!='hmk.worker-status/v1'
            or not integer(worker.get('updated_ns')) or not member(worker.get('state'),RECEIPT_STATES)):
        return None
    started=worker.get('started_ns')
    if (config.get('worker_daily_utc') is not None or started is not None) and not integer(started): return None
    phases=worker.get('phases')
    if not isinstance(phases,dict) or not (phases or worker['state']=='running'): return None
    for name,receipt in phases.items():
        if (name not in PHASE_NAMES or not isinstance(receipt,dict) or not member(receipt.get('state'),PHASE_STATES)
                or not all(receipt.get(k) is None or isinstance(receipt[k],str) for k in ('reason_code','alert_id'))):
            return None
    return worker
def atomic(path,value):
    import tempfile
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    fd,name=tempfile.mkstemp(dir=path.parent,prefix='.observation-')
    try:
        with os.fdopen(fd,'w') as stream:
            json.dump(value,stream); stream.flush(); os.fsync(stream.fileno())
        os.replace(name,path)
        fd=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)
    finally:
        if os.path.exists(name): os.unlink(name)

class ReadOnlyInbox:
    """Only the selected bound producer journal; never the canonical memory DB."""
    def __init__(self,path,binding): self.path=Path(path); self.binding=binding
    @contextmanager
    def connect(self):
        # Read-only URI deliberately refuses to create an absent journal.
        from urllib.parse import quote
        con=sqlite3.connect('file:'+quote(str(self.path.resolve()),safe='/')+'?mode=ro',uri=True,timeout=1)
        try:
            con.row_factory=sqlite3.Row
            rows=con.execute('SELECT value FROM binding').fetchall()
            if len(rows)!=1 or json.loads(rows[0][0])!=self.binding: raise ValueError('producer binding mismatch')
            yield con
        finally: con.close()

class Observer:
    def __init__(self,config):
        self.config=config; self.client=Client(config['base_url'],config['token_file'])
        self.embedding_probe=config.get('embedding_probe')
        self.named_embedding_probes=config.get('named_embedding_probes', {})
        if (not isinstance(self.named_embedding_probes, dict) or len(self.named_embedding_probes)>2
                or any(not re.fullmatch(r'[a-zA-Z0-9-]{1,32}', name) for name in self.named_embedding_probes)):
            raise ValueError('bounded named DMK receivers required')
        commands=list(self.named_embedding_probes.values())
        if self.embedding_probe is not None:
            commands.append(self.embedding_probe)
        for args in commands:
            if (not isinstance(args,list) or not 1<=len(args)<=24
                    or any(not isinstance(arg,str) or not arg or len(arg)>4096 for arg in args)
                    or not Path(args[0]).is_absolute()):
                raise ValueError('explicit bounded DMK embedding probe required')
        self.state=Path(config['state_dir']); self.state.mkdir(mode=0o700,parents=True,exist_ok=True)
        if self.state.is_symlink() or self.state.stat().st_mode&0o077: raise ValueError('private observer state required')
        self.lock=open(self.state/'observer.lock','a+b')
        try:fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BaseException:
            self.lock.close();raise
        self.db=sqlite3.connect(self.state/'projection.sqlite'); self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('CREATE TABLE IF NOT EXISTS projections(id TEXT PRIMARY KEY,revision INTEGER,content TEXT,accepted INTEGER)')
        self.db.execute('CREATE TABLE IF NOT EXISTS binding(value TEXT PRIMARY KEY)')
        mode=config.get('worker_mode','continuous')
        scope=config.get('worker_systemd_scope','user')
        if mode not in ('continuous','oneshot') or scope not in ('user','system'):
            raise ValueError('unsupported worker supervision')
        unit=config.get('worker_unit')
        if unit and not re.fullmatch(r'[A-Za-z0-9_.@:-]+\.service',unit):
            raise ValueError('selected service unit required')
        if mode=='oneshot' and not unit:
            raise ValueError('oneshot supervision requires a service unit')
        daily=config.get('worker_daily_utc')
        if daily is not None:
            if mode!='oneshot' or not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',daily):
                raise ValueError('explicit daily UTC cadence required')
            grace=config.get('worker_cadence_grace_seconds')
            if type(grace) is not int or not 1<=grace<=86400:
                raise ValueError('bounded cadence grace required')
        selected={k:config.get(k) for k in ('producer_id','observer_id','receiving_scope','resource_ref','inbox','inbox_binding','worker_state_dir','worker_unit','base_url')}
        # Preserve old default bindings; changed semantics need a new state dir.
        if mode!='continuous': selected['worker_mode']=mode
        if scope!='user': selected['worker_systemd_scope']=scope
        if daily is not None:
            selected['worker_daily_utc']=daily
            selected['worker_cadence_grace_seconds']=config['worker_cadence_grace_seconds']
        if config.get('capture_state_dir') is not None:
            if not re.fullmatch('[a-f0-9]{64}',config.get('capture_binding_sha256','')):
                raise ValueError('selected capture binding digest required')
            selected['capture_state_dir']=config['capture_state_dir']
            selected['capture_binding_sha256']=config['capture_binding_sha256']
        binding=json.dumps(selected,sort_keys=True)
        prior=self.db.execute('SELECT value FROM binding').fetchone()
        if prior and prior[0]!=binding: raise ValueError('observer binding changed; explicit reconciliation required')
        with self.db: self.db.execute('INSERT OR IGNORE INTO binding VALUES(?)',(binding,))
        sys.path.insert(0,str(Path(config['hmk_source'])/'scripts'))
        self.provider=importlib.import_module('provider_status')
        if not hasattr(self.provider,'safe_projection'): raise ValueError('qualified safe HMK projection required')
        self.inbox=ReadOnlyInbox(config['inbox'],config['inbox_binding'])
    def change_worker_cadence(self, successor):
        """Change only the expected daily start time under the existing observer lock."""
        key='worker_daily_utc'
        before=self.config.get(key)
        after=successor.get(key)
        if (self.config.get('worker_mode')!='oneshot' or before is None
                or not isinstance(after,str) or not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',after)
                or dict(self.config,worker_daily_utc=after)!=successor):
            raise ValueError('compatible configured daily cadence change required')
        with self.db:
            raw=self.db.execute('SELECT value FROM binding').fetchone()[0]
            binding=json.loads(raw)
            if binding.get(key)!=before:
                raise ValueError('retained cadence differs from current profile')
            binding[key]=after
            self.db.execute('UPDATE binding SET value=? WHERE value=?',(json.dumps(binding,sort_keys=True),raw))
        return dict(previous_daily_utc=before,daily_utc=after,processing_invoked=False)

    def project(self,fields):
        value=dict(schema='daimon-alerts/v1',producer_id=self.config['producer_id'],receiving_scope=self.config['receiving_scope'],resource_ref=self.config['resource_ref'],**fields)
        content=json.dumps(value,sort_keys=True,separators=(',',':'))
        row=self.db.execute('SELECT revision,content,accepted FROM projections WHERE id=?',(value['incident_id'],)).fetchone()
        if row and row[1]==content: revision=row[0]; accepted=bool(row[2])
        else:
            revision=row[0]+1 if row else 1; accepted=False
            with self.db: self.db.execute('INSERT INTO projections VALUES(?,?,?,0) ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,content=excluded.content,accepted=0',(value['incident_id'],revision,content))
        if not accepted:
            value['revision']=revision
            result=self.client.call('PUT',f"/v1/incidents/{value['producer_id']}/{value['incident_id']}",value)
            if result.get('revision')!=revision or result.get('incident_id')!=value['incident_id']: raise Unavailable()
            with self.db: self.db.execute('UPDATE projections SET accepted=1 WHERE id=? AND revision=?',(value['incident_id'],revision))
        return revision
    def missed_invocation(self,worker):
        """True when no worker run started at today's expected time (None if no daily time is set)."""
        daily=self.config.get('worker_daily_utc')
        if daily is None: return None
        hour,minute=map(int,daily.split(':'))
        now=time.time(); scheduled=int(now)//86400*86400+hour*3600+minute*60
        if now<scheduled+self.config['worker_cadence_grace_seconds']: scheduled-=86400
        return worker['started_ns']//1_000_000_000<scheduled  # required by read_receipt
    def source_state(self):
        source=None
        self.observation_kind=None
        self.recovered=False  # only a finished reading may close an open incident (observation_incident)
        self.reading_ns=None  # that reading's updated_ns: it must be later than the incident's evidence
        self.unit_failed=False
        failed=False  # the unit itself confirms a failed run: no receipt is needed to say so
        try:
            properties=None
            unit=self.config.get('worker_unit')
            if unit:
                command=['systemctl']
                if self.config.get('worker_systemd_scope','user')=='user': command.append('--user')
                command.extend(['show',unit,'--property=LoadState,Type,ActiveState,Result,ExecMainCode,ExecMainStatus'])
                observed=subprocess.run(command,capture_output=True,text=True,timeout=2)
                properties=dict(line.split('=',1) for line in observed.stdout.splitlines() if '=' in line)
                # A failed or incomplete reply proves nothing about the worker.
                if observed.returncode or not {'LoadState','Type','ActiveState','Result','ExecMainCode','ExecMainStatus'} <= set(properties):
                    return 'observation_unreadable',source
                oneshot=self.config.get('worker_mode','continuous')=='oneshot'
                failed=(properties['LoadState']=='loaded' and properties['ActiveState'] not in ('active','activating')
                        and (not oneshot or (properties['Type']=='oneshot' and properties['Result']!='success'
                             and not (properties['Result']=='exit-code' and properties['ExecMainStatus']=='2'))))
            path=Path(self.config['worker_state_dir'])/'worker-status.json'
            if not path.exists():
                if properties and properties.get('LoadState')=='loaded' and properties.get('ActiveState')=='failed':
                    self.observation_kind='launch_failure'
                    return 'worker_stopped',source
                self.observation_kind='unobserved'
                return 'observation_unreadable',source
            worker=read_receipt(path.read_bytes(),self.config,time.time_ns())
            if worker is None: raise ValueError()  # nothing was written or decided from it
            source=worker['updated_ns']//1000000000
            if unit:
                if properties.get('LoadState')!='loaded': return 'observation_unreadable',source
                active=properties.get('ActiveState')
                if self.config.get('worker_mode','continuous')=='oneshot':
                    if properties.get('Type')!='oneshot': return 'observation_unreadable',source
                    if active not in ('active','activating'):
                        # A finished run is judged by what the unit declares: Result=success
                        # means systemd counted its exit as success (SuccessExitStatus may
                        # include 2, the worker's "work remains"), whatever the status.
                        # Successful inactive units may be garbage-collected and reloaded
                        # with code 0: the fresh HMK receipt is required.
                        # Exit 2 without that declaration preserves pending work, not a lost worker.
                        success=(properties.get('Result')=='success' and
                                 properties.get('ExecMainCode') in ('0','1'))
                        pending=(properties.get('Result')=='exit-code' and
                                 properties.get('ExecMainCode')=='1' and
                                 properties.get('ExecMainStatus')=='2' and
                                 worker.get('state')=='pending')
                        completed=((success or pending) and
                                   active in ('inactive','failed') and
                                   worker.get('state') in ('pending','idle'))
                        if not completed:
                            # A stopped run must not hide a missed daily start: both are said.
                            if self.missed_invocation(worker):
                                self.observation_kind='missed_invocation_after_stop'
                                return 'observation_stale',source
                            self.unit_failed=failed
                            return 'worker_stopped',source
                elif active not in ('active','activating'):
                    self.unit_failed=failed
                    return 'worker_stopped',source
            age=time.time()-source
            if worker.get('state')=='running' and age>self.config['stalled_seconds']: return 'worker_stalled',source
            if age>self.config['source_freshness_seconds']: return 'observation_stale',source
            # Finite budget exhaustion is normal; a retained phase failure is not.
            # Keep it open across a new invocation's empty/running projection:
            # starting a retry does not establish recovery of the blocked phase.
            blocked_path=self.state/'blocked-phases.json'
            blocked=set(json.loads(blocked_path.read_text())) if blocked_path.exists() else set()
            for phase,receipt in worker['phases'].items():
                if receipt.get('state') in {'idle','complete'}:
                    blocked.discard(phase)
                elif (receipt.get('state') in {'pending','deferred'} and not receipt.get('alert_id')
                        and receipt.get('reason_code') not in {
                            'navigation_budget_exhausted','index_budget_exhausted','waiting_for_capture'}):
                    blocked.add(phase)
            if blocked_path.exists() or blocked:
                atomic(blocked_path,sorted(blocked))
            if blocked:
                self.observation_kind='phase_pending'
                return 'worker_stalled',source
            if self.missed_invocation(worker):
                self.observation_kind='missed_invocation'
                return 'observation_stale',source
            # A run in progress is not evidence of recovery. A oneshot worker is judged when its run has
            # finished (unit no longer active: until the new run's first checkpoint the receipt may still
            # be the previous run's); a continuous worker when a phase has finished.
            self.reading_ns=worker['updated_ns']
            if self.config.get('worker_mode','continuous')=='oneshot':
                self.recovered=(not unit or properties['ActiveState'] not in ('active','activating')) and worker['state']!='running'
            else:
                self.recovered=bool(worker['phases'])
            return 'healthy',source
        except (OSError,ValueError,subprocess.TimeoutExpired):
            # The receipt cannot be read, but a failure the unit confirms is never hidden by that.
            self.unit_failed=failed
            return ('worker_stopped' if failed else 'observation_unreadable'),source
    def evidence_after(self,prior,confirm=False):
        """The moment after which a receipt may close `prior`: its opening, or its last confirmation by
        a unit failure, whichever is later (ns on this host's realtime clock, the clock DMK's
        updated_ns uses). The opening is the incident's source_at (whole seconds: the second after it
        counts). An older incident without one is opened, for this purpose, at this observer's first
        tick that meets it. `confirm` records a unit failure now."""
        path=self.state/'incident-evidence.json'
        record=json.loads(path.read_text()) if path.exists() else {}
        if record.get('incident_id')!=prior['incident_id'] or type(record.get('after_ns')) is not int: record={}
        opened=(prior['source_at']+1)*1_000_000_000 if type(prior.get('source_at')) is int else None
        if confirm or (opened is None and not record):
            record=dict(incident_id=prior['incident_id'],after_ns=time.time_ns())
            atomic(path,record)
        return max(t for t in (opened,record.get('after_ns')) if t is not None)
    def observation_incident(self,code,source):
        # Persist recurrence identity separately; ticks do not create new alerts.
        path=self.state/'source-incident.json'
        prior=json.loads(path.read_text()) if path.exists() else None
        if prior and prior['processing_state']=='open':
            after=self.evidence_after(prior)
            if code=='healthy' and (not getattr(self,'recovered',True)
                                    or (getattr(self,'reading_ns',None) or 0)<=after):
                # Only a finished reading written after the incident's evidence closes it.
                self.project(prior); return prior['problem_code']
        if code=='healthy':
            if prior and prior['processing_state']=='open':
                prior.update(processing_state='resolved',updated_at=int(time.time()),summary='Safe worker observation restored.',severity='info')
                atomic(path,prior); self.project(prior)
            elif prior: self.project(prior)
            return
        detail=getattr(self,'observation_kind',None)
        summary={'unobserved':'HMK worker not started or unobserved: no first worker receipt.',
                 'launch_failure':'HMK worker launch failed before publishing a receipt.',
                 'capture_unreadable':'HMK capture supervision cannot be read; source coverage is unconfirmed.',
                 'phase_pending':'Memory processing is blocked on retained phase work; inspect and explicitly recover the producer.',
                 'missed_invocation':'No HMK worker run started at the expected daily time.',
                 'missed_invocation_after_stop':'No HMK worker run started at the expected daily time, and the last run stopped without finishing.'}.get(detail,
                 'Worker observation requires attention: '+code.replace('_',' ')+'.')
        if code=='observation_unreadable' and prior and prior['processing_state']=='open':
            # A read with a part missing (any way of failing) neither closes nor changes what is open;
            # only a complete healthy read closes it. A confirmed failure is not unreadable: it is said.
            self.project(prior); return
        if prior and prior['processing_state']=='open' and prior['problem_code']==code:
            if code=='worker_stopped' and getattr(self,'unit_failed',False): self.evidence_after(prior,confirm=True)
            if prior['summary']!=summary:
                prior.update(summary=summary,updated_at=int(time.time()))
                atomic(path,prior)
            self.project(prior); return
        if prior and prior['processing_state']=='open':
            prior.update(processing_state='resolved',updated_at=int(time.time()),summary='Observation failure replaced by a newer diagnosed state.',severity='info')
            self.project(prior)
        import uuid
        now=int(time.time())
        value=dict(incident_id='observation-'+uuid.uuid4().hex,operation_id=self.config['observer_id'],phase='observation',severity='error',problem_code=code,summary=summary,action=ACTIONS[code],source_at=now,updated_at=now,processing_state='open',work_preserved=True)
        atomic(path,value); self.project(value)
        if code=='worker_stopped' and getattr(self,'unit_failed',False): self.evidence_after(value,confirm=True)
    def reconcile_budget(self, phase, expected_sha256, reason):
        """Operator correction of a diagnosed stale phase classification.

        This does not complete producer work. Automatic observation still holds
        actual failures until a successful receipt; the operator must first
        establish that this retained diagnostic misclassified finite work.
        """
        import hashlib
        if phase not in {'capture','index'} or not isinstance(reason,str) or not 1 <= len(reason.strip()) <= 500:
            raise ValueError('explicit bounded diagnostic correction required')
        worker_path=Path(self.config['worker_state_dir'])/'worker-status.json'
        raw=worker_path.read_bytes()
        if hashlib.sha256(raw).hexdigest()!=expected_sha256:
            raise ValueError('worker receipt changed; inspect current evidence')
        worker=json.loads(raw); receipt=worker.get('phases',{}).get(phase,{})
        expected={'capture':'navigation_budget_exhausted','index':'index_budget_exhausted'}[phase]
        if worker.get('state')!='pending' or receipt.get('state')!='pending' or receipt.get('reason_code')!=expected or receipt.get('alert_id'):
            raise ValueError('only a verified finite-budget classification can be corrected')
        key=hashlib.sha256((phase+expected_sha256).encode()).hexdigest()
        audit_path=self.state/('budget-reconciliation-'+key+'.json')
        identity=dict(phase=phase,worker_sha256=expected_sha256,reason=reason)
        if audit_path.exists():
            audit=json.loads(private_text(audit_path))
            if audit['identity']!=identity:raise ValueError('retained reconciliation differs')
            if audit.get('state')=='complete':return audit['receipt']
        else:
            blocked_path=self.state/'blocked-phases.json'
            blocked=json.loads(private_text(blocked_path))
            prior=json.loads(private_text(self.state/'source-incident.json'))
            if phase not in blocked or prior['processing_state']!='open' or prior['problem_code']!='worker_stalled':
                raise ValueError('matching retained phase diagnostic required')
            audit=dict(identity=identity,state='prepared',blocked_before=blocked,incident_before=prior)
            atomic(audit_path,audit)
        blocked_path=self.state/'blocked-phases.json'
        blocked=set(json.loads(private_text(blocked_path)));blocked.discard(phase)
        atomic(blocked_path,sorted(blocked))
        code,_=self.source_state()
        if code!='healthy' or worker_path.read_bytes()!=raw:
            blocked=set(json.loads(private_text(blocked_path)));blocked.add(phase)
            atomic(blocked_path,sorted(blocked))
            raise ValueError('other or changed unhealthy observation remains; correction refused')
        prior=dict(audit['incident_before'])
        prior.update(processing_state='resolved',updated_at=int(time.time()),severity='info',
            summary='Prior phase diagnostic explicitly corrected: finite budget exhausted; producer work remains pending.')
        atomic(self.state/'source-incident.json',prior)
        revision=self.project(prior)
        result=dict(diagnostic_corrected=True,producer_work_completed=False,processing_invoked=False,
            incident_id=prior['incident_id'],revision=revision)
        audit.update(state='complete',receipt=result);atomic(audit_path,audit)
        return result

    def embedding_incident(self):
        self.check_embedding_probe(self.state/'embedding-probe.json', self.embedding_probe)
        for name, command in self.named_embedding_probes.items():
            self.check_embedding_probe(self.state/f'embedding-probe.{name}.json', command, name)

    def check_embedding_probe(self, path, command, name=None):
        # Independent of worker activity. One retained sample and issue per route.
        receiver=f'{name}’s memory' if name else 'The selected memory'
        operation=self.config['observer_id'] + (f':{name}' if name else '')
        sample=json.loads(private_text(path)) if path.exists() else {}
        incident=sample.get('incident')
        if incident:
            self.project(incident)
        if command is None:
            return
        now=int(time.time())
        if 0<=now-sample.get('attempt_at',0)<300:
            return
        atomic(path,dict(sample,attempt_at=now))
        try:
            result=subprocess.run(command,stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL,timeout=15)
            healthy=result.returncode==0
        except (OSError,subprocess.TimeoutExpired):
            healthy=False
        if healthy and incident and incident['processing_state']=='open':
            incident=dict(incident,processing_state='resolved',severity='info',
                          updated_at=now,summary=f'{receiver} embedding space passed its live check.')
        elif not healthy and (not incident or incident['processing_state']=='resolved'):
            import uuid
            incident=dict(incident_id='embedding-'+uuid.uuid4().hex,
                operation_id='embedding-'+hashlib.sha256(operation.encode()).hexdigest(),
                phase='index',severity='error',problem_code='service_unavailable',
                summary=f'{receiver} embedding space did not pass its live check.',
                action='Check the selected model and its index. Recover through the memory producer and verify retrieval.',
                source_at=now,updated_at=now,processing_state='open',work_preserved=True)
        atomic(path,dict(attempt_at=now,checked_at=now,healthy=healthy,incident=incident))
        if incident:
            self.project(incident)

    def retire(self):
        """Explicitly retire a stopped route; never change producer work."""
        path=self.state/'source-incident.json'
        if path.exists():
            value=json.loads(private_text(path))
            if value.get('phase')!='observation' or value.get('operation_id')!=self.config['observer_id']:
                raise ValueError('owned observation incident required')
            if value['processing_state']=='open':
                value.update(processing_state='resolved',updated_at=int(time.time()),severity='info',
                    summary='Observation route explicitly retired by its operator.',
                    action='Retained producer work and delivery receipts are unchanged; no source recovery is inferred.')
                atomic(path,value)
            self.project(value)
        paths=[self.state/'embedding-probe.json']
        paths.extend(self.state/f'embedding-probe.{name}.json' for name in self.named_embedding_probes)
        for embedding_path in paths:
            if not embedding_path.exists():
                continue
            sample=json.loads(private_text(embedding_path))
            incident=sample.get('incident')
            if incident and incident['processing_state']=='open':
                incident.update(processing_state='resolved',severity='info',updated_at=int(time.time()),
                                summary='Memory embedding observation was retired by its operator.')
                atomic(embedding_path,sample)
            if incident:
                self.project(incident)
        status=self.client.call('POST','/v1/observers/'+self.config['observer_id']+'/retire',
            dict(receiving_scope=self.config['receiving_scope']))
        if any(o['observer_id']==self.config['observer_id'] for o in status['observers']):raise Unavailable()
        receipt=dict(observer_id=self.config['observer_id'],receiving_scope=self.config['receiving_scope'],
            retired=True,processing_invoked=False)
        atomic(self.state/'retirement.json',receipt)
        return receipt
    def tick(self):
        if (self.state/'retirement.json').exists():raise ValueError('retired observation needs explicit reconciliation')
        code,source=self.source_state(); accepted=0; service='available'
        try:
            cursor=0
            # HMK initializes its own outbox at first invocation. A bound
            # journal without that table is expected before its first receipt.
            with self.inbox.connect() as con:
                outbox=bool(con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='operational_alerts'").fetchone())
            if not outbox and self.observation_kind not in ('unobserved','launch_failure'):
                raise ValueError('missing initialized operational outbox')
            # Bounded source window; next tick resumes with stable accepted rows.
            for _ in range(10):
                page=self.provider.safe_projection(self.inbox,after=cursor,limit=100) if outbox else dict(items=[],next_cursor=None)
                for record in page['items']:
                    self.project(record); accepted+=1
                cursor=page['next_cursor']
                if cursor is None: break
            else: raise ValueError('source projection capacity exceeded')
        except (OSError,ValueError,sqlite3.Error):
            if code=='healthy':  # an outbox that cannot be read never hides a confirmed failure
                code='observation_unreadable'; self.observation_kind=None
        except Unavailable: service='unavailable'
        try:
            if service=='available':
                code=self.observation_incident(code,source) or code
                if self.config.get('capture_state_dir') is not None:
                    from capture_supervisor import safe_projection
                    for record in safe_projection(self.config['capture_state_dir'],self.config['capture_binding_sha256'])['items']:
                        self.project(record)
                self.client.call('PUT','/v1/observers/'+self.config['observer_id'],dict(receiving_scope=self.config['receiving_scope'],source_at=source,source_state=code))
                self.embedding_incident()
        except (OSError,ValueError):
            code='observation_unreadable';self.observation_kind='capture_unreadable'
            try:
                self.observation_incident(code,source)
                self.client.call('PUT','/v1/observers/'+self.config['observer_id'],dict(receiving_scope=self.config['receiving_scope'],source_at=source,source_state=code))
            except Unavailable:service='unavailable'
        except Unavailable: service='unavailable'
        result=dict(schema='daimon-alerts.observer/v1',observed_at=int(time.time()),source_state=code,source_at=source,service_state=service,accepted_projections=accepted)
        if self.observation_kind is not None: result['observation_kind']=self.observation_kind
        atomic(self.state/'status.json',result)
        return result

def adopt_capture(config, prior_config):
    """Add only capture observation, retaining accepted revisions in a new state.

    The source observer must be stopped. Its lock and original state survive;
    failed adoption removes only the newly created destination.
    """
    import shutil
    from capture_supervisor import safe_projection
    keys={'state_dir','capture_state_dir','capture_binding_sha256'}
    if (any(k in prior_config for k in keys-{'state_dir'}) or
            {k:v for k,v in config.items() if k not in keys} !=
            {k:v for k,v in prior_config.items() if k not in keys}):
        raise ValueError('capture-only compatible successor required')
    safe_projection(config['capture_state_dir'],config['capture_binding_sha256'])
    source=Path(prior_config['state_dir'])
    if not (source/'projection.sqlite').is_file():raise ValueError('retained observer state required')
    destination=Path(config['state_dir']).absolute()
    if destination.exists() or any(p.is_symlink() for p in destination.parents):
        raise ValueError('new private observer state required')
    old=Observer(prior_config)
    try:
        destination.mkdir(mode=0o700)
        try:
            target=sqlite3.connect(destination/'projection.sqlite')
            try:
                old.db.backup(target)
                if target.execute('PRAGMA quick_check').fetchone()!=('ok',):raise ValueError('verified observer snapshot required')
                binding=json.loads(target.execute('SELECT value FROM binding').fetchone()[0])
                binding.update(capture_state_dir=config['capture_state_dir'],capture_binding_sha256=config['capture_binding_sha256'])
                with target:target.execute('UPDATE binding SET value=?',(json.dumps(binding,sort_keys=True),))
                count=target.execute('SELECT count(*) FROM projections').fetchone()[0]
            finally:target.close()
            for name in ('source-incident.json','status.json','producer-status.json'):
                if (source/name).exists():atomic(destination/name,json.loads(private_text(source/name)))
            new=Observer(config)
            new.db.close();new.lock.close()
        except BaseException:
            shutil.rmtree(destination);raise
    finally:
        old.db.close();old.lock.close()
    return dict(capture_observation_adopted=True,retained_projections=count,processing_invoked=False)

def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(); parser.add_argument('--config',required=True); parser.add_argument('--once',action='store_true')
    parser.add_argument('--adopt-capture-from');parser.add_argument('--retire',action='store_true')
    parser.add_argument('--reconcile-budget-phase',choices=['capture','index'])
    parser.add_argument('--change-worker-cadence-to', help='Exact successor configuration; only the daily UTC time may change')
    parser.add_argument('--worker-sha256');parser.add_argument('--reason');args=parser.parse_args()
    try:
        config=json.loads(private_text(args.config))
        if args.adopt_capture_from:
            print(json.dumps(adopt_capture(config,json.loads(private_text(args.adopt_capture_from)))));return
        observer=Observer(config)
        if args.change_worker_cadence_to:
            try:
                successor=json.loads(private_text(args.change_worker_cadence_to))
                print(json.dumps(observer.change_worker_cadence(successor)))
                return
            finally:observer.db.close();observer.lock.close()
        if args.reconcile_budget_phase:
            try:print(json.dumps(observer.reconcile_budget(args.reconcile_budget_phase,args.worker_sha256,args.reason)));return
            finally:observer.db.close();observer.lock.close()
        if args.retire:
            try:print(json.dumps(observer.retire()));return
            finally:observer.db.close();observer.lock.close()
        while True:
            result=observer.tick()
            if args.once: print(json.dumps(result)); return
            time.sleep(max(2,min(60,config.get('interval_seconds',10))))
    except Exception: raise SystemExit('safe observer failed; inspect private source/binding and retained state') from None
if __name__=='__main__': main()
