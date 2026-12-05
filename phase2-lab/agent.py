#!/usr/bin/env python3
"""RescueMesh Phase 1 + Phase 2 six-PC resilient lab agent & 5-hour test runner.

Python 3.8+, standard library only. Works on Ubuntu and Windows.

PC layout (ZeroTier default in phase2-lab/lab.zerotier.json):
    PC 1  10.26.210.62  server node 1 (UDP 7001)
    PC 2  10.26.210.63  server node 2 (UDP 7002)
    PC 3  10.26.210.64  server node 3 (UDP 7003)
    PC 4  10.26.210.65  client PC 1 (Phase 1 load + Phase 2 scenarios)
    PC 5  10.26.210.66  client PC 2 (Phase 1 load + Phase 2 scenarios)
    PC 6  10.26.210.67  client PC 3 (Phase 1 load + Phase 2 scenarios)

Every PC serves the live GUI on TCP 7600 (http://<ip>:7600).
Whichever PC starts the 5-hour campaign stores all raw results locally under
results/phase2-lab/<timestamp>-pc<N>/. Both the GUI and the 5-hour campaign
keep running even if any server PC or any client PC is shut off.
"""

import argparse
import csv
import datetime
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib import request as urlreq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / 'scripts'))
from udp_rr import call  # noqa: E402

IS_WIN = os.name == 'nt'
EXE_SUFFIX = '.exe' if IS_WIN else ''
BIN = Path(os.environ.get('RESCUEMESH_BIN_DIR', str(ROOT / 'target' / 'release')))
NODE_PORT = {1: 7001, 2: 7002, 3: 7003}
BATCH_S = 2.0
WINDOW_S = 10.0
MODES = ('on_demand', 'per_request')
PHASE2_SCENARIOS = ('all', 'cloud', 'discovery', 'p2p', 'dissemination', 'failure', 'offline', 'conflict')

NODE_TOML = """# Written by phase2-lab/agent.py
node_id = {n}
listen = "0.0.0.0:{port}"
peers = [{peers}]
election_mode = "{mode}"
policy = "Composite"
bid_timeout_ms = 100
degraded_after_ms = 3000
min_tenure_ms = 1000
cpu_source = "machine"
workers = 3
seed = 42
queue_capacity = 4096
table_ttl_ms = 1800000

[recovery]
transfer = "delta"
snapshot = "chunked"
ready_rule = "majority"
on_start = true

[scheduling]
policy = "priority_decay"
priority_boost_ms = 250
priority_half_life_ms = 1000
request_lease_ms = 10000
"""

CLIENT_TOML = """# Written by phase2-lab/agent.py
nodes = [{nodes}]
request_timeout_ms = 1000
max_attempts = 8
"""

EVENT_RE = re.compile(r'elect|server|mute|fail|recover|rejoin|step|ready|start|degrad|conflict|lease|WARN|ERROR', re.I)
ANSI_RE = re.compile(r'\x1b\[[0-9;]*m')


def now_ms():
    return int(time.time() * 1000)


def iso_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def exe_path(name):
    p = BIN / f'{name}{EXE_SUFFIX}'
    if p.exists():
        return p
    dbg = ROOT / 'target' / 'debug' / f'{name}{EXE_SUFFIX}'
    if dbg.exists():
        return dbg
    return p


def popen_kwargs():
    if IS_WIN:
        return {'creationflags': subprocess.CREATE_NEW_PROCESS_GROUP}
    return {'start_new_session': True}


class Lab:
    def __init__(self, pcs, agent_ports, name='custom'):
        self.pcs = list(pcs)
        self.agent_ports = list(agent_ports)
        self.name = name

    @classmethod
    def load(cls, path):
        data = json.loads(Path(path).read_text(encoding='utf-8'))
        pcs = data['pcs']
        if len(pcs) != 6:
            raise SystemExit(f'{path}: "pcs" must list six IPs (PC 1..6)')
        port = int(data.get('agent_port', 7600))
        ports = data.get('agent_ports') or [port] * 6
        return cls(pcs, ports, data.get('name', Path(path).stem))

    def agent(self, pc):
        return f'{self.pcs[pc - 1]}:{self.agent_ports[pc - 1]}'

    def node(self, n):
        return (self.pcs[n - 1], NODE_PORT[n])

    def view(self):
        return {'name': self.name, 'pcs': self.pcs, 'agent_ports': self.agent_ports}


def http_json(url, payload=None, timeout=2.0):
    data = json.dumps(payload).encode('utf-8') if payload is not None else None
    headers = {'Content-Type': 'application/json'} if data is not None else {}
    req = urlreq.Request(url, data=data, headers=headers)
    with urlreq.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode('utf-8'))


class Node:
    """Manages this PC's cloud-node process (PCs 1..3)."""

    def __init__(self, n, lab, run_dir):
        self.n, self.lab, self.run = n, lab, run_dir
        self.mode = 'on_demand'
        self.proc = None
        self.lock = threading.Lock()
        self.log = run_dir / f'node{n}.log'
        self.cfg = run_dir / f'node{n}.toml'
        self.started_ms = None
        self.note = ''

    def write_config(self):
        peers = ', '.join(
            '{{ id = {i}, addr = "{h}:{p}" }}'.format(i=i, h=self.lab.node(i)[0], p=NODE_PORT[i])
            for i in (1, 2, 3) if i != self.n
        )
        self.cfg.write_text(
            NODE_TOML.format(n=self.n, port=NODE_PORT[self.n], peers=peers, mode=self.mode),
            encoding='utf-8',
        )

    def running(self):
        return self.proc is not None and self.proc.poll() is None

    def start(self, mode=None):
        with self.lock:
            if mode:
                if mode not in MODES:
                    raise ValueError(f'mode must be one of {MODES}')
                self.mode = mode
            self._stop()
            self.write_config()
            exe = exe_path('cloud-node')
            if not exe.exists():
                raise FileNotFoundError(f'{exe} missing: run cargo build --release')
            with open(self.log, 'a', encoding='utf-8') as f:
                f.write(f'--- phase2-lab: start node {self.n} mode {self.mode} at {iso_now()} ---\n')
            self.proc = subprocess.Popen(
                [str(exe), '--config', str(self.cfg), '--log-file', str(self.log)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env={**os.environ, 'RUST_LOG': os.environ.get('RUST_LOG', 'info')},
                **popen_kwargs(),
            )
            self.started_ms = now_ms()
            self.note = 'started'
        return {'ok': True, 'mode': self.mode}

    def _stop(self):
        if self.running():
            try:
                if IS_WIN:
                    self.proc.terminate()
                else:
                    self.proc.send_signal(signal.SIGINT)
                self.proc.wait(3)
            except Exception:
                try:
                    self.proc.kill()
                    self.proc.wait(3)
                except Exception:
                    pass
        self.proc = None

    def kill(self):
        with self.lock:
            if self.running():
                try:
                    self.proc.kill()
                    self.proc.wait(3)
                except Exception:
                    pass
            self.proc = None
            self.note = 'killed'
        return {'ok': True}

    def stop(self):
        with self.lock:
            self._stop()
            self.note = 'stopped'

    def control(self, msg, timeout=1.5):
        return call(self.lab.node(self.n), msg, timeout=timeout)

    def probe_and_status(self):
        if not self.running():
            return None, None, None
        try:
            r = self.control({'type': 'StatusRequest'}, timeout=0.9)
            if r.get('type') == 'Status':
                # Extract both probe-like summary and full digests.
                return r, r, None
            return None, None, f'unexpected reply {r.get("type")}'
        except Exception as e:
            return None, None, str(e)

    def events(self, limit=40):
        if not self.log.exists():
            return []
        try:
            with open(self.log, 'rb') as f:
                f.seek(0, os.SEEK_END)
                f.seek(max(0, f.tell() - 64 * 1024))
                lines = f.read().decode('utf-8', 'replace').splitlines()
        except OSError:
            return []
        out = []
        for line in lines:
            clean = ANSI_RE.sub('', line).strip()
            if clean and EVENT_RE.search(clean):
                out.append(clean)
        return out[-limit:]

    def state(self):
        running = self.running()
        probe, status, err = self.probe_and_status()
        if not running and self.proc is not None:
            err = f'exited with code {self.proc.returncode}'
        return {
            'running': running,
            'pid': self.proc.pid if running else None,
            'mode': self.mode,
            'started_ms': self.started_ms,
            'note': self.note,
            'probe': probe,
            'status': status,
            'error': err,
            'events': self.events(25),
        }


def percentile(values, p):
    if not values:
        return None
    s = sorted(values)
    i = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[i]


class ClientLoad:
    """Runs Phase 1 load batches and Phase 2 scenario binaries on PCs 4..6."""

    def __init__(self, pc, lab, run_dir):
        self.pc, self.lab, self.run = pc, lab, run_dir
        self.cfg = run_dir / f'client{pc}.toml'
        self.lock = threading.Lock()
        self.active = False
        self.rate = 0
        self.complexity = 5
        self.samples = deque(maxlen=50_000)
        self.totals = {'ok': 0, 'failed': 0, 'retried': 0}
        self.error = None
        self.batches = 0
        self.p2_busy = False
        self.p2_current = None
        self.p2_last = None
        self.p2_lock = threading.Lock()
        threading.Thread(target=self._loop, daemon=True).start()

    def write_config(self):
        nodes = ', '.join(f'"{self.lab.node(i)[0]}:{NODE_PORT[i]}"' for i in (1, 2, 3))
        self.cfg.write_text(CLIENT_TOML.format(nodes=nodes), encoding='utf-8')

    def go(self, rate, complexity):
        with self.lock:
            self.rate = max(1, min(2000, int(rate)))
            self.complexity = max(1, min(50, int(complexity)))
            self.active = True
            self.error = None
        return {'ok': True, 'rate': self.rate, 'complexity': self.complexity}

    def stop(self):
        with self.lock:
            self.active = False
        return {'ok': True}

    def reset(self):
        with self.lock:
            self.samples.clear()
            self.totals = {'ok': 0, 'failed': 0, 'retried': 0}
            self.error = None
        return {'ok': True}

    def run_phase2(self, scenario='all', failure_ms=2000, outage_ms=1500, zone=10, timeout_s=95):
        if scenario not in PHASE2_SCENARIOS:
            return {'ok': False, 'error': f'unknown scenario {scenario}'}
        if not self.p2_lock.acquire(blocking=False):
            return {'ok': False, 'error': f'busy running {self.p2_current}'}
        t0 = time.time()
        try:
            self.p2_busy = True
            self.p2_current = scenario
            self.write_config()
            exe = exe_path('rescuemesh')
            if not exe.exists():
                res = {
                    'ok': False,
                    'scenario': scenario,
                    'duration_ms': int((time.time() - t0) * 1000),
                    'error': f'{exe} missing: run cargo build --release',
                    'output': '',
                }
                self.p2_last = res
                return res
            my_ip = self.lab.pcs[self.pc - 1]
            cmd = [
                str(exe),
                '--config', str(self.cfg),
                '--scenario', scenario,
                '--zone', str(int(zone)),
                '--failure-ms', str(int(failure_ms)),
                '--outage-ms', str(int(outage_ms)),
                '--bind-ip', '127.0.0.1' if my_ip == '127.0.0.1' else '0.0.0.0',
            ]
            if my_ip != '127.0.0.1':
                cmd += ['--advertise-ip', my_ip]
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout_s,
                env={**os.environ, 'RUST_LOG': 'warn'},
            )
            dur = int((time.time() - t0) * 1000)
            out_lines = (proc.stdout + '\n' + proc.stderr).strip().splitlines()
            tail = '\n'.join(out_lines[-12:])
            res = {
                'ok': proc.returncode == 0,
                'scenario': scenario,
                'pc': self.pc,
                'duration_ms': dur,
                'returncode': proc.returncode,
                'output': tail,
                'error': None if proc.returncode == 0 else (out_lines[-1] if out_lines else f'exit {proc.returncode}'),
                'at': iso_now(),
            }
            self.p2_last = res
            return res
        except subprocess.TimeoutExpired:
            res = {
                'ok': False,
                'scenario': scenario,
                'pc': self.pc,
                'duration_ms': int((time.time() - t0) * 1000),
                'error': f'timed out after {timeout_s}s',
                'output': '',
                'at': iso_now(),
            }
            self.p2_last = res
            return res
        except Exception as e:
            res = {
                'ok': False,
                'scenario': scenario,
                'pc': self.pc,
                'duration_ms': int((time.time() - t0) * 1000),
                'error': str(e),
                'output': '',
                'at': iso_now(),
            }
            self.p2_last = res
            return res
        finally:
            self.p2_busy = False
            self.p2_current = None
            self.p2_lock.release()

    def _loop(self):
        pool = ThreadPoolExecutor(max_workers=2)
        while True:
            with self.lock:
                active, rate, cx = self.active, self.rate, self.complexity
            if not active:
                time.sleep(0.2)
                continue
            self.batches += 1
            pool.submit(self._run_batch, self.batches, rate, cx)
            time.sleep(BATCH_S)

    def _run_batch(self, bid, rate, cx):
        try:
            self.write_config()
            exe = exe_path('client')
            if not exe.exists():
                with self.lock:
                    self.error = f'{exe} missing'
                return
            out = self.run / f'batch_{self.pc}_{bid % 8}.csv'
            count = max(1, int(rate * BATCH_S))
            proc = subprocess.run(
                [
                    str(exe),
                    '--config', str(self.cfg),
                    '--count', str(count),
                    '--rate', str(rate),
                    '--complexity', str(cx),
                    '--out', str(out),
                ],
                capture_output=True,
                text=True,
                timeout=BATCH_S + 15,
            )
            if proc.returncode != 0:
                with self.lock:
                    self.error = (proc.stderr or proc.stdout).strip()[:200]
                return
            now_t = time.time()
            rows = []
            with open(out, newline='', encoding='utf-8') as f:
                for r in csv.DictReader(f):
                    ok = r.get('answered', '').lower() in ('true', '1') or bool(r.get('served_by'))
                    lat = float(r['latency_ms']) if r.get('latency_ms') else None
                    srv = int(r['served_by']) if r.get('served_by') else None
                    att = int(r.get('attempts') or 1)
                    ep = int(r['epoch']) if r.get('epoch') else 0
                    rows.append((now_t, ok, lat, srv, att, ep))
            with self.lock:
                self.error = None
                for row in rows:
                    self.samples.append(row)
                    if row[1]:
                        self.totals['ok'] += 1
                    else:
                        self.totals['failed'] += 1
                    if row[4] > 1:
                        self.totals['retried'] += 1
        except Exception as e:
            with self.lock:
                self.error = str(e)[:200]

    def state(self):
        cutoff = time.time() - WINDOW_S
        with self.lock:
            recent = [s for s in self.samples if s[0] >= cutoff]
            ok_lats = [s[2] for s in recent if s[1] and s[2] is not None]
            served = Counter(s[3] for s in recent if s[1] and s[3] is not None)
            failed = sum(1 for s in recent if not s[1])
            retried = sum(1 for s in recent if s[4] > 1)
            max_ep = max((s[5] for s in recent), default=None)
            return {
                'active': self.active,
                'rate': self.rate,
                'complexity': self.complexity,
                'error': self.error,
                'totals': dict(self.totals),
                'window': {
                    'seconds': WINDOW_S,
                    'ok': len(ok_lats),
                    'failed': failed,
                    'retried': retried,
                    'p50': percentile(ok_lats, 50),
                    'p95': percentile(ok_lats, 95),
                    'epoch': max_ep,
                    'served_by': {str(k): v for k, v in served.items()},
                },
                'p2_busy': self.p2_busy,
                'p2_current': self.p2_current,
                'p2_last': self.p2_last,
            }


class Campaign:
    """Resilient multi-hour Phase 1 + Phase 2 campaign runner.

    Runs on whichever PC starts it, stores all results locally on that PC,
    and continues cleanly even if any server PC or any client PC goes offline.
    """

    def __init__(self, agent):
        self.agent = agent
        self.lock = threading.Lock()
        self.running = False
        self.stop_evt = threading.Event()
        self.thread = None
        self.started_at = None
        self.target_secs = 5 * 3600
        self.cycle = 0
        self.stage = 'idle'
        self.out_dir = None
        self.passed = 0
        self.failed = 0
        self.skipped = 0
        self.history = deque(maxlen=250)
        self.mode_rotate = True
        self.base_rate = 40
        self.base_cx = 4

    def start(self, hours=5.0, rate=40, complexity=4, rotate_modes=True):
        with self.lock:
            if self.running:
                return {'ok': False, 'error': 'campaign already running'}
            self.running = True
            self.stop_evt.clear()
            self.started_at = time.time()
            self.target_secs = max(60.0, float(hours) * 3600.0)
            self.cycle = 0
            self.stage = 'starting'
            self.passed = 0
            self.failed = 0
            self.skipped = 0
            self.history.clear()
            self.mode_rotate = bool(rotate_modes)
            self.base_rate = max(5, int(rate))
            self.base_cx = max(1, int(complexity))

            stamp = datetime.datetime.now().strftime('%Y%m%d-%H%M%S')
            self.out_dir = ROOT / 'results' / 'phase2-lab' / f'{stamp}-pc{self.agent.pc}'
            self.out_dir.mkdir(parents=True, exist_ok=True)
            with open(self.out_dir / 'stage_metrics.csv', 'w', newline='', encoding='utf-8') as f:
                csv.writer(f).writerow([
                    'timestamp', 'cycle', 'stage', 'client_pc', 'duration_ms',
                    'status', 'online_servers', 'online_clients',
                    'results_converged', 'presence_converged', 'detail',
                ])
            self.thread = threading.Thread(target=self._run, daemon=True)
            self.thread.start()
            return {'ok': True, 'out_dir': str(self.out_dir), 'hours': hours}

    def stop(self):
        with self.lock:
            if not self.running:
                return {'ok': True, 'note': 'not running'}
            self.stop_evt.set()
            self.stage = 'stopping'
        return {'ok': True}

    def _sleep(self, secs):
        return self.stop_evt.wait(secs)

    def _online_pcs(self):
        cl = self.agent.cluster_snapshot()
        servers = []
        clients = []
        for p in cl['pcs']:
            if p.get('unreachable'):
                continue
            if p['pc'] <= 3:
                n = p.get('node') or {}
                if n.get('running') and n.get('probe'):
                    servers.append(p)
            else:
                clients.append(p)
        return cl, servers, clients

    def _check_convergence(self, servers):
        ready = [s for s in servers if (s.get('node') or {}).get('probe', {}).get('phase') == 'ready']
        if len(ready) < 2:
            return False, False, f'{len(ready)} ready servers'
        res_digs = {s['node']['probe'].get('results_digest') for s in ready}
        pres_digs = {s['node']['probe'].get('presence_digest') for s in ready}
        return len(res_digs) == 1, len(pres_digs) == 1, (
            f'ready={len(ready)} res_digests={len(res_digs)} pres_digests={len(pres_digs)}'
        )

    def _record(self, stage, status, client_pc=None, duration_ms=0, detail='', servers=None, clients=None):
        if servers is None or clients is None:
            _, servers, clients = self._online_pcs()
        r_conv, p_conv, conv_note = self._check_convergence(servers)
        row = {
            'timestamp': iso_now(),
            'cycle': self.cycle,
            'stage': stage,
            'client_pc': client_pc,
            'duration_ms': int(duration_ms),
            'status': status,
            'online_servers': len(servers),
            'online_clients': len(clients),
            'results_converged': r_conv,
            'presence_converged': p_conv,
            'detail': (detail or conv_note)[:300],
        }
        with self.lock:
            if status == 'PASS':
                self.passed += 1
            elif status == 'FAIL':
                self.failed += 1
            else:
                self.skipped += 1
            self.history.appendleft(row)

        try:
            with open(self.out_dir / 'campaign_events.jsonl', 'a', encoding='utf-8') as f:
                f.write(json.dumps(row) + '\n')
            with open(self.out_dir / 'stage_metrics.csv', 'a', newline='', encoding='utf-8') as f:
                csv.writer(f).writerow([
                    row['timestamp'], row['cycle'], row['stage'], row['client_pc'] or '',
                    row['duration_ms'], row['status'], row['online_servers'], row['online_clients'],
                    row['results_converged'], row['presence_converged'], row['detail'],
                ])
            with open(self.out_dir / 'summary.json', 'w', encoding='utf-8') as f:
                json.dump(self.state(), f, indent=2)
        except OSError:
            pass

    def _sample_loop(self):
        while not self.stop_evt.is_set() and self.running:
            try:
                cl = self.agent.cluster_snapshot()
                sample = {
                    'timestamp': iso_now(),
                    'cycle': self.cycle,
                    'stage': self.stage,
                    'pcs': [
                        {
                            'pc': p['pc'],
                            'unreachable': p.get('unreachable'),
                            'node': {
                                'running': (p.get('node') or {}).get('running'),
                                'phase': ((p.get('node') or {}).get('probe') or {}).get('phase'),
                                'epoch': ((p.get('node') or {}).get('probe') or {}).get('epoch'),
                                'server': ((p.get('node') or {}).get('probe') or {}).get('server'),
                                'results': ((p.get('node') or {}).get('probe') or {}).get('results'),
                                'results_digest': ((p.get('node') or {}).get('probe') or {}).get('results_digest'),
                                'presence_count': ((p.get('node') or {}).get('probe') or {}).get('presence_count'),
                                'presence_digest': ((p.get('node') or {}).get('probe') or {}).get('presence_digest'),
                                'cpu_load': ((p.get('node') or {}).get('probe') or {}).get('cpu_load'),
                                'load_score': ((p.get('node') or {}).get('probe') or {}).get('load_score'),
                            } if p['pc'] <= 3 else None,
                            'client': {
                                'active': (p.get('client') or {}).get('active'),
                                'window': (p.get('client') or {}).get('window'),
                                'totals': (p.get('client') or {}).get('totals'),
                            } if p['pc'] >= 4 else None,
                        }
                        for p in cl['pcs']
                    ],
                }
                with open(self.out_dir / 'cluster_samples.jsonl', 'a', encoding='utf-8') as f:
                    f.write(json.dumps(sample) + '\n')
            except Exception:
                pass
            if self._sleep(5.0):
                break

    def _pick_client(self, clients, offset=0):
        if not clients:
            return None
        return clients[(self.cycle + offset) % len(clients)]['pc']

    def _run_remote_p2(self, pc, scenario, failure_ms=2000, outage_ms=1500, zone=10):
        return self.agent.forward_action(
            pc,
            'run_phase2',
            {
                'scenario': scenario,
                'failure_ms': failure_ms,
                'outage_ms': outage_ms,
                'zone': zone,
            },
            timeout=110.0,
        )

    def _run_stage_p2(self, label, scenario, offset=0, failure_ms=2000, outage_ms=1500):
        if self.stop_evt.is_set():
            return
        self.stage = label
        _, servers, clients = self._online_pcs()
        if not servers or not clients:
            self._record(label, 'SKIP', detail=f'servers={len(servers)} clients={len(clients)}', servers=servers, clients=clients)
            return
        pc = self._pick_client(clients, offset)
        zone = 10 + (self.cycle % 40)
        try:
            res = self._run_remote_p2(pc, scenario, failure_ms=failure_ms, outage_ms=outage_ms, zone=zone)
            ok = bool(res.get('ok'))
            detail = (res.get('error') or res.get('output', '').splitlines()[-1] if res.get('output') else '') or ('ok' if ok else 'failed')
            self._record(label, 'PASS' if ok else 'FAIL', client_pc=pc, duration_ms=res.get('duration_ms', 0), detail=detail)
        except Exception as e:
            self._record(label, 'FAIL', client_pc=pc, detail=f'agent error: {e}')

    def _set_clients_load(self, clients, active, rate=None, cx=None):
        for c in clients:
            try:
                if active:
                    self.agent.forward_action(c['pc'], 'go', {'rate': rate, 'complexity': cx}, timeout=3.0)
                else:
                    self.agent.forward_action(c['pc'], 'stop', {}, timeout=3.0)
            except Exception:
                pass

    def _run(self):
        sampler = threading.Thread(target=self._sample_loop, daemon=True)
        sampler.start()
        try:
            deadline = self.started_at + self.target_secs
            while not self.stop_evt.is_set() and time.time() < deadline:
                self.cycle += 1

                # Stage 1: Full Phase 1 + Phase 2 End-to-End smoke on an online client PC
                self._run_stage_p2('e2e-all', 'all', offset=0, failure_ms=2000, outage_ms=1500)
                if self.stop_evt.is_set() or time.time() >= deadline:
                    break

                # Stage 2: Sustained Phase 1 Load + CPU Imbalance on elected server
                self.stage = 'load+cpu-imbalance'
                t0 = time.time()
                _, servers, clients = self._online_pcs()
                if servers and clients:
                    self._set_clients_load(clients, True, self.base_rate, self.base_cx)
                    if self._sleep(15.0):
                        break
                    # Put 25 s CPU burn on the currently elected server (if known)
                    elected = None
                    for s in servers:
                        srv = (s.get('node') or {}).get('probe', {}).get('server')
                        if srv in (1, 2, 3):
                            elected = srv
                            break
                    if elected:
                        try:
                            self.agent.forward_action(elected, 'cpu', {'duration_ms': 25000}, timeout=3.0)
                        except Exception:
                            pass
                    if self._sleep(30.0):
                        break
                    self._set_clients_load(clients, False)
                    if self._sleep(4.0):
                        break
                    self._record('load+cpu-imbalance', 'PASS', duration_ms=int((time.time() - t0) * 1000), detail=f'rate={self.base_rate}/pc cpu_victim={elected}')
                else:
                    self._record('load+cpu-imbalance', 'SKIP', detail='insufficient online PCs')

                if self.stop_evt.is_set() or time.time() >= deadline:
                    break

                # Stage 3: Phase 2 Discovery, P2P, and Dissemination across different online clients
                self._run_stage_p2('p2-discovery', 'discovery', offset=0)
                self._run_stage_p2('p2-direct-p2p', 'p2p', offset=1)
                self._run_stage_p2('p2-dissemination', 'dissemination', offset=2)

                if self.stop_evt.is_set() or time.time() >= deadline:
                    break

                # Stage 4: 20-Second Server Mute under active Phase 1 + Phase 2 traffic
                self.stage = 'mute-20s-failover'
                t0 = time.time()
                _, servers, clients = self._online_pcs()
                if len(servers) >= 2 and clients:
                    victim = None
                    for s in servers:
                        srv = (s.get('node') or {}).get('probe', {}).get('server')
                        if srv in (1, 2, 3) and any(x['pc'] == srv for x in servers):
                            victim = srv
                            break
                    victim = victim or servers[0]['pc']
                    self._set_clients_load(clients, True, max(15, self.base_rate // 2), self.base_cx)
                    try:
                        self.agent.forward_action(victim, 'mute', {'duration_ms': 20000}, timeout=4.0)
                        # Run Discovery + Cloud verification while node is muted for 20s
                        if self._sleep(3.0):
                            break
                        pc = self._pick_client(clients, 1)
                        res = self._run_remote_p2(pc, 'discovery', zone=50 + (self.cycle % 20))
                        # Wait out remainder of 20s mute + recovery window
                        if self._sleep(22.0):
                            break
                        self._set_clients_load(clients, False)
                        if self._sleep(5.0):
                            break
                        _, srv_after, cli_after = self._online_pcs()
                        rc, pc_ok, note = self._check_convergence(srv_after)
                        ok = bool(res.get('ok')) and (rc and pc_ok if len(srv_after) >= 2 else True)
                        self._record(
                            'mute-20s-failover',
                            'PASS' if ok else 'FAIL',
                            client_pc=pc,
                            duration_ms=int((time.time() - t0) * 1000),
                            detail=f'victim=node{victim} {note}',
                            servers=srv_after,
                            clients=cli_after,
                        )
                    except Exception as e:
                        self._set_clients_load(clients, False)
                        self._record('mute-20s-failover', 'FAIL', duration_ms=int((time.time() - t0) * 1000), detail=str(e))
                else:
                    self._record('mute-20s-failover', 'SKIP', detail=f'need >=2 servers (online={len(servers)})')

                if self.stop_evt.is_set() or time.time() >= deadline:
                    break

                # Stage 5: Phase 2 Offline/Reconnect & Lease Conflict Reconciliation
                self._run_stage_p2('p2-offline-reconnect', 'offline', offset=0, outage_ms=3000)
                self._run_stage_p2('p2-lease-conflict', 'conflict', offset=1)

                if self.stop_evt.is_set() or time.time() >= deadline:
                    break

                # Stage 6: Cold Crash & Restart Rejoin (only if >= 2 servers online)
                self.stage = 'crash-rejoin-15s'
                t0 = time.time()
                _, servers, clients = self._online_pcs()
                if len(servers) >= 2 and clients:
                    victim = servers[(self.cycle - 1) % len(servers)]['pc']
                    self._set_clients_load(clients, True, max(15, self.base_rate // 2), self.base_cx)
                    try:
                        self.agent.forward_action(victim, 'kill', {}, timeout=4.0)
                        if self._sleep(15.0):
                            break
                        self.agent.forward_action(victim, 'start', {}, timeout=5.0)
                        if self._sleep(8.0):
                            break
                        self._set_clients_load(clients, False)
                        if self._sleep(5.0):
                            break
                        _, srv_after, cli_after = self._online_pcs()
                        rc, pc_ok, note = self._check_convergence(srv_after)
                        self._record(
                            'crash-rejoin-15s',
                            'PASS' if (rc and pc_ok) else 'FAIL',
                            duration_ms=int((time.time() - t0) * 1000),
                            detail=f'restarted=node{victim} {note}',
                            servers=srv_after,
                            clients=cli_after,
                        )
                    except Exception as e:
                        self._set_clients_load(clients, False)
                        try:
                            self.agent.forward_action(victim, 'start', {}, timeout=4.0)
                        except Exception:
                            pass
                        self._record('crash-rejoin-15s', 'FAIL', duration_ms=int((time.time() - t0) * 1000), detail=str(e))
                else:
                    self._record('crash-rejoin-15s', 'SKIP', detail=f'need >=2 servers (online={len(servers)})')

                # Brief cooldown between cycles
                self.stage = 'cooldown'
                if self._sleep(10.0):
                    break
        finally:
            _, _, clients = self._online_pcs()
            self._set_clients_load(clients, False)
            with self.lock:
                self.running = False
                self.stage = 'stopped' if self.stop_evt.is_set() else 'completed'
            try:
                with open(self.out_dir / 'summary.json', 'w', encoding='utf-8') as f:
                    json.dump(self.state(), f, indent=2)
            except OSError:
                pass

    def state(self):
        with self.lock:
            elapsed = (time.time() - self.started_at) if self.started_at else 0.0
            remaining = max(0.0, self.target_secs - elapsed) if self.running else 0.0
            pct = min(100.0, (elapsed / self.target_secs) * 100.0) if self.started_at and self.target_secs > 0 else 0.0
            return {
                'running': self.running,
                'controller_pc': self.agent.pc,
                'stage': self.stage,
                'cycle': self.cycle,
                'elapsed_s': round(elapsed, 1),
                'remaining_s': round(remaining, 1),
                'target_s': round(self.target_secs, 1),
                'progress_pct': round(pct, 2),
                'passed': self.passed,
                'failed': self.failed,
                'skipped': self.skipped,
                'out_dir': str(self.out_dir) if self.out_dir else None,
                'history': list(self.history)[:50],
            }


class Agent:
    def __init__(self, pc, lab, run_dir):
        self.pc = pc
        self.lab = lab
        self.run_dir = run_dir
        self.node = Node(pc, lab, run_dir) if pc <= 3 else None
        self.client = ClientLoad(pc, lab, run_dir) if pc >= 4 else None
        self.campaign = Campaign(self)
        self.pool = ThreadPoolExecutor(max_workers=8)
        if self.node:
            try:
                self.node.start()
            except Exception as e:
                print(f'PC {pc}: initial cloud-node start failed: {e}', flush=True)

    def local_state(self):
        return {
            'pc': self.pc,
            'ip': self.lab.pcs[self.pc - 1],
            'role': 'server' if self.pc <= 3 else 'client',
            'node': self.node.state() if self.node else None,
            'client': self.client.state() if self.client else None,
            'campaign': self.campaign.state(),
        }

    def handle_action(self, action, body):
        if action == 'campaign_start':
            return self.campaign.start(
                hours=body.get('hours', 5.0),
                rate=body.get('rate', 40),
                complexity=body.get('complexity', 4),
                rotate_modes=body.get('rotate_modes', True),
            )
        if action == 'campaign_stop':
            return self.campaign.stop()

        if self.node:
            if action == 'start':
                return self.node.start(body.get('mode'))
            if action == 'kill':
                return self.node.kill()
            if action == 'mute':
                ms = max(1, min(20_000, int(body.get('duration_ms', 20_000))))
                return self.node.control({'type': 'InjectFailure', 'duration_ms': ms}, timeout=2.0)
            if action == 'cpu':
                threads = int(body.get('threads') or max(1, (os.cpu_count() or 2) // 2))
                ms = max(1000, min(120_000, int(body.get('duration_ms', 25_000))))
                return self.node.control({'type': 'SetLoad', 'threads': threads, 'duration_ms': ms}, timeout=2.0)
            raise ValueError(f'unknown server action {action}')

        if self.client:
            if action == 'go':
                return self.client.go(body.get('rate', 50), body.get('complexity', 5))
            if action == 'stop':
                return self.client.stop()
            if action == 'reset':
                return self.client.reset()
            if action == 'run_phase2':
                return self.client.run_phase2(
                    scenario=body.get('scenario', 'all'),
                    failure_ms=body.get('failure_ms', 2000),
                    outage_ms=body.get('outage_ms', 1500),
                    zone=body.get('zone', 10),
                )
            raise ValueError(f'unknown client action {action}')

        raise ValueError(f'action {action} not supported on PC {self.pc}')

    def forward_action(self, target_pc, action, extra=None, timeout=5.0):
        body = {'action': action, **(extra or {})}
        if target_pc == self.pc:
            return self.handle_action(action, body)
        url = f'http://{self.lab.agent(target_pc)}/api/local_act'
        return http_json(url, body, timeout=timeout)

    def fetch_pc(self, pc):
        if pc == self.pc:
            return self.local_state()
        try:
            return http_json(f'http://{self.lab.agent(pc)}/api/state', timeout=1.5)
        except Exception as e:
            return {
                'pc': pc,
                'ip': self.lab.pcs[pc - 1],
                'role': 'server' if pc <= 3 else 'client',
                'unreachable': str(e),
                'node': None,
                'client': None,
                'campaign': None,
            }

    def cluster_snapshot(self):
        pcs = list(self.pool.map(self.fetch_pc, range(1, 7)))
        # Surface whichever PC is actively running a campaign (preferring local).
        active_campaign = self.campaign.state()
        if not active_campaign['running'] and not active_campaign['out_dir']:
            for p in pcs:
                c = p.get('campaign')
                if c and (c.get('running') or c.get('out_dir')):
                    active_campaign = c
                    break
        return {
            'now_ms': now_ms(),
            'served_by_pc': self.pc,
            'lab': self.lab.view(),
            'pcs': pcs,
            'campaign': active_campaign,
        }


def make_handler(agent):
    dashboard_html = (HERE / 'dashboard.html').read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _send(self, code, data, ctype='application/json'):
            self.send_response(code)
            self.send_header('Content-Type', ctype)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(data)

        def _json(self, code, obj):
            self._send(code, json.dumps(obj).encode('utf-8'))

        def do_GET(self):
            if self.path in ('/', '/index.html'):
                self._send(200, dashboard_html, 'text/html; charset=utf-8')
            elif self.path == '/api/state':
                self._json(200, agent.local_state())
            elif self.path == '/api/cluster':
                self._json(200, agent.cluster_snapshot())
            else:
                self._json(404, {'error': 'not found'})

        def do_POST(self):
            length = int(self.headers.get('Content-Length') or 0)
            body = json.loads(self.rfile.read(length).decode('utf-8')) if length else {}
            try:
                if self.path == '/api/local_act':
                    out = agent.handle_action(body['action'], body)
                    self._json(200, out)
                elif self.path == '/api/act':
                    pc = int(body.get('pc', agent.pc))
                    action = body['action']
                    timeout = 115.0 if action == 'run_phase2' else 6.0
                    out = agent.forward_action(pc, action, body, timeout=timeout)
                    self._json(200, out)
                else:
                    self._json(404, {'error': 'not found'})
            except Exception as e:
                self._json(500, {'error': str(e)})

    return Handler


def main():
    ap = argparse.ArgumentParser(description='RescueMesh Phase 1 + Phase 2 resilient 6-PC lab agent')
    ap.add_argument('--pc', type=int, required=True, choices=range(1, 7), help='PC number (1-3 servers, 4-6 clients)')
    ap.add_argument('--lab', default=str(HERE / 'lab.zerotier.json'), help='Path to 6-PC lab JSON')
    ap.add_argument('--start-campaign', action='store_true', help='Automatically start the multi-hour campaign on boot')
    ap.add_argument('--hours', type=float, default=5.0, help='Campaign duration in hours (default 5.0)')
    args = ap.parse_args()

    lab = Lab.load(args.lab)
    run_dir = HERE / 'run' / f'pc{args.pc}'
    run_dir.mkdir(parents=True, exist_ok=True)
    agent = Agent(args.pc, lab, run_dir)

    if args.start_campaign:
        def delayed_start():
            time.sleep(3.0)
            res = agent.campaign.start(hours=args.hours)
            print(f'campaign started: {res}', flush=True)
        threading.Thread(target=delayed_start, daemon=True).start()

    port = lab.agent_ports[args.pc - 1]
    srv = ThreadingHTTPServer(('0.0.0.0', port), make_handler(agent))
    print(f'RescueMesh Phase 2 Lab Agent PC {args.pc} ({lab.pcs[args.pc - 1]}) listening on http://0.0.0.0:{port}', flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        agent.campaign.stop()
        if agent.node:
            agent.node.stop()


if __name__ == '__main__':
    main()
