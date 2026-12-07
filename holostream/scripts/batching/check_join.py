#!/usr/bin/env python3
import pathlib,re,sys
out=pathlib.Path(sys.argv[1])
counts=[]
for side in ('trip','location'):
    matches=re.findall(r'records_emitted=(\d+)',(out/f'producer_{side}.log').read_text())
    if not matches: sys.exit(f'FAIL: missing {side} producer count')
    counts.append(int(matches[-1]))
from taxi_expected import expected as calc_expected
expected,want=calc_expected(sys.argv[2],min(counts))
rows=re.findall(r'records=(\d+) violations=(\d+) checksum=(-?\d+)',(out/'check.log').read_text())
if not rows: sys.exit('FAIL: no joined output reported')
n,v,c=map(int,rows[-1])
print(f'Inputs={counts}; expected={expected}; received={n}; violations={v}; checksum={c} (expected {want})')
if (n,v,c)!=(expected,0,want): sys.exit('FAIL: incomplete or incorrect output; inspect logs and drain time')
print('PASS: count, output invariants and checksum agree (exact duplicate check if HOLO_JOIN_CHECK=1)')
