#!/usr/bin/env python3
import argparse, os, re, signal, subprocess, threading, time, json
from pathlib import Path
p=argparse.ArgumentParser(); p.add_argument('-topic'); p.add_argument('-phases',required=True); p.add_argument('-file',required=True); a=p.parse_args()
parts=[x.split(':',1) for x in a.phases.split(',')]; phases=','.join(f'{float(r)/2}:{d}' for r,d in parts)
state=Path('join_prime_count.json'); offset=json.loads(state.read_text()) if state.exists() else 0
children=[]; lock=threading.Lock(); events={}; totals={}
def stop(*_):
    for c in children:
        if c.poll() is None: c.terminate()
    for c in children:
        try: c.wait(timeout=5)
        except subprocess.TimeoutExpired: c.kill()
    raise SystemExit(143)
signal.signal(signal.SIGTERM,stop); signal.signal(signal.SIGINT,stop)
start=time.time_ns()+10_000_000_000
rx=re.compile(r'\[PHASE\] (\d+)/(\d+) (start|end) unix_ms=(\d+) rate=([\d.]+)(?: sent=(\d+) achieved=([\d.]+))?')
def read(side,c):
    with open(f'join_{offset}_{side}.log','w') as f:
        for line in c.stdout:
            f.write(line); f.flush(); m=rx.search(line)
            with lock:
                if m:
                    i,n,kind,ts,rate,sent,ach=m.groups(); key=(i,kind); e=events.setdefault(key,{}); e[side]=(int(ts),float(rate),int(sent or 0),float(ach or 0))
                    if len(e)==2:
                        x,y=e.values(); target=x[1]+y[1]; stamp=max(x[0],y[0])
                        msg=f'[PHASE] {i}/{n} {kind} unix_ms={stamp} rate={target:.3f}'
                        if kind=='end': msg+=f' sent={x[2]+y[2]} achieved={2*min(x[3],y[3]):.3f}'
                        print(msg,flush=True)
                m=re.search(r'records_emitted=(\d+)',line)
                if m: totals[side]=int(m.group(1))
threads=[]
for side in ('trip','location'):
    c=subprocess.Popen([os.path.join(os.environ['BIN_DIR'],'joinProducer'),'-topic',a.topic+'-'+side,'-side',side,'-phases',phases,'-start-ns',str(start),'-start-id',str(offset),'-file',a.file],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True); children.append(c)
    t=threading.Thread(target=read,args=(side,c),daemon=True); t.start(); threads.append(t)
for t in threads: t.join()
if any(c.wait()!=0 for c in children) or len(totals)!=2 or len(set(totals.values()))!=1: raise SystemExit('Join producer failure or mismatched counts')
n=totals['trip']; print(f'[WORKLOAD] records_emitted={2*n}',flush=True)
if not state.exists(): state.write_text(json.dumps(n))
