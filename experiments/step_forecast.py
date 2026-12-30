"""Offline, chronological step-duration benchmark. Python standard library only."""

import argparse
import heapq
import math
import os
import random
import sqlite3
from collections import defaultdict, deque
from contextlib import closing
from datetime import datetime
from pathlib import Path
from statistics import mean, median


def load(path):
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        return db.execute('''
            SELECT s.ts, s.session_id, s.provider, s.model, s.agent, s.project,
                   s.context_chars, s.model_ms,
                   max(s.ts, coalesce(s.model_start_at,s.ts) + s.model_ms,
                       s.ts + coalesce(s.step_interval_ms,0)),
                   p.model_ms_p50, p.model_ms_p90
            FROM steps s LEFT JOIN step_predictions p ON p.step_id=s.id
            WHERE s.kind='primary' AND s.status='completed' AND s.quality='exact'
              AND s.model_ms > 0 ORDER BY s.ts, s.id
        ''').fetchall()


def examples(rows):
    # History becomes visible only after completion, including in overlapping sessions.
    pending = []
    recent = defaultdict(lambda: deque(maxlen=5))
    counts = defaultdict(int)
    for i, (ts, sid, provider, model, agent, project, ctx, y, end, lo, hi) in enumerate(rows):
        while pending and pending[0][0] < ts:
            _, _, session, duration, chars = heapq.heappop(pending)
            recent[session].append((duration, chars))
            counts[session] += 1
        prev = recent[sid]
        ctx = ctx or 0
        x = (provider, model, agent, project, ctx, counts[sid],
             ctx - prev[-1][1] if prev else 0, prev[-1][0] if prev else 0,
             median(d for d, _ in prev) if prev else 0)
        heapq.heappush(pending, (end, i, sid, y, ctx))
        yield ts, end, x, y, (lo, hi)


def grow(data, rng, depth=0):
    # Extremely randomized regression tree. Split on log duration to limit outlier influence.
    best, split = 0, None
    if depth < 10 and len(data) >= 60:
        total = sum(z for _, _, z in data)
        n = len(data)
        for j in rng.sample(range(len(data[0][0])), 5):
            threshold = rng.choice(data)[0][j]
            if j < 4:
                test = lambda x, j=j, t=threshold: x[j] == t
            else:
                test = lambda x, j=j, t=threshold: x[j] <= t
            left = [row for row in data if test(row[0])]
            k = len(left)
            if min(k, n-k) < 25:
                continue
            gain = (sum(z for _, _, z in left) - k*total/n)**2 / (k*(n-k))
            if gain > best:
                best, split = gain, (test, left)
    if split is None:
        return None, sorted(y for _, y, _ in data), None
    test, left = split
    right = [row for row in data if not test(row[0])]
    return test, grow(left, rng, depth+1), grow(right, rng, depth+1)


def quantiles(values):
    return tuple(values[math.ceil(len(values)*q)-1] for q in (.5, .9))


def predict(forest, x):
    # Approximate each leaf's distribution with 20 equally weighted order statistics.
    votes = []
    for tree in forest:
        while tree[0] is not None:
            tree = tree[1] if tree[0](x) else tree[2]
        leaf = tree[1]
        votes.extend(leaf[(2*i+1)*len(leaf)//40] for i in range(20))
    return quantiles(sorted(votes))


def report(name, rows):
    errors = [abs(y-m) for y, (m, h) in rows]
    loss = mean((.9 if y >= h else -.1)*(y-h) for y, (m, h) in rows)
    print(f'{name:10} n={len(rows)} MAE={mean(errors)/1000:.3f}s '
          f'MedAE={median(errors)/1000:.3f}s P50={mean(y<=m for y,(m,h) in rows):.1%} '
          f'P90={mean(y<=h for y,(m,h) in rows):.1%} loss90={loss/1000:.3f}s')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    home = Path(os.environ.get('XDG_DATA_HOME', Path.home()/'.local/share'))
    parser.add_argument('--db', type=Path, default=home/'opencode-budget/budget.db')
    args = parser.parse_args()
    data = list(examples(load(args.db)))
    if len(data) < 100:
        parser.error('Need at least 100 exact primary steps')
    cutoff = data[len(data)*4//5][0]
    train = [(x,y,math.log(y)) for ts,end,x,y,_ in data if end < cutoff]
    if len(train) < 60:
        parser.error('Insufficient completed training history')
    print('train:', len(train), 'test starts:', datetime.fromtimestamp(cutoff/1000))
    rng = random.Random(42)
    forest = [grow(rng.sample(train, len(train)*3//4), rng) for _ in range(32)]
    baseline = quantiles(sorted(y for _, y, _ in train))
    test = [(y, baseline, predict(forest,x), old) for ts,_,x,y,old in data if ts >= cutoff]
    paired = [row for row in test if None not in row[3]]
    for label, sample, names in [('holdout', test, ['fixed','forest']),
                                 ('matched', paired, ['fixed','forest','recorded'])]:
        if sample:
            print(label)
            for i, name in enumerate(names, 1):
                report(name, [(row[0],row[i]) for row in sample])


if __name__ == '__main__':
    main()
