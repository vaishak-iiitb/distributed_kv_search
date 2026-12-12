#!/usr/bin/env python3
# Used by docs/phase3/atomic-publish.md. Run: python3 scripts/replay_model.py
#
# Does replaying a log of PUT / DELETE / CAS ops onto the FINAL state (what a
# restarted node does here) always reproduce that final state? And the same
# question for a version max-register (apply only if version > stored).
import itertools
VALS = ['A', 'B']
ops_cas = [('put', v) for v in VALS] + [('del', None)] + \
          [('cas', e, n) for e in [None] + VALS for n in VALS]
def apply(state, op):
    if op[0] == 'put': return op[1]
    if op[0] == 'del': return None
    if op[0] == 'cas': return op[2] if state == op[1] else state
def run(start, log):
    s = start
    for op in log: s = apply(s, op)
    return s
bad = None
for n in range(1, 5):
    for log in itertools.product(ops_cas, repeat=n):
        final = run(None, log)
        if run(final, log) != final:
            bad = (log, final, run(final, log)); break
    if bad: break
print('CAS replay counterexample:', bad)
# max-register: op = (version, value); apply iff version > stored version
ops_max = [(v, x) for v in range(1, 4) for x in VALS]
def run_max(start, log):
    s = start
    for v, x in log:
        if s is None or v > s[0]: s = (v, x)
    return s
bad = None
for n in range(1, 5):
    for log in itertools.product(ops_max, repeat=n):
        final = run_max(None, log)
        if run_max(final, log) != final: bad = (log, final); break
    if bad: break
print('max-register replay counterexample:', bad)
