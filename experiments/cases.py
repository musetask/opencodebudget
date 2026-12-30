"""Offline 9+1 replay. Only aggregate usage and whitelisted task text leave SQLite."""
import re
import sqlite3
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
import os
import math
import subprocess
import json
from statistics import mean

HOME = Path(os.getenv('XDG_DATA_HOME', Path.home()/'.local/share'))


def day(s):
    return int(datetime.fromisoformat('2026-'+s).replace(tzinfo=timezone.utc).timestamp()*1000)


def read_db(name):
    return sqlite3.connect((HOME/name).as_uri()+'?mode=ro', uri=True)


def tasks():
    bounds = day('11-20'), day('12-30')
    budget = read_db('opencode-budget/budget.db')
    steps = defaultdict(list)
    for sid, *row in budget.execute('''SELECT session_id,ts,provider,model,quality,
        input_tokens+output_tokens+reasoning_tokens+cache_read+cache_write,context_chars
        FROM steps WHERE kind='primary' AND ts>=? AND ts<? ORDER BY ts''', bounds):
        steps[sid].append(row)
    budget.close()
    db = read_db('opencode/opencode.db')
    data = []
    for sid, directory in db.execute('''SELECT id,directory FROM session_v2
            WHERE parent_id IS NULL AND fork_session_id IS NULL'''):
        if sid not in steps:
            continue
        start = None
        for kind, ts, value in db.execute('''SELECT type,time_created,
            CASE type WHEN 'user' THEN json_extract(data,'$.text')
                      WHEN 'idle' THEN json_extract(data,'$.outcome') END
            FROM session_message WHERE session_id=? AND type IN ('user','assistant','idle')
            AND time_created>=? AND time_created<? ORDER BY seq''', (sid,*bounds)):
            if kind == 'user':
                start = ts if start is None else False
                n, text = 0, value or ''
            elif kind == 'assistant' and start:
                n += 1
            elif kind == 'idle':
                if start and value == 'succeeded' and n and ts>start:
                    rows = [r for r in steps[sid] if start<=r[0]<=ts]
                    if (len(rows)==n and len({(r[1],r[2]) for r in rows})==1
                            and all(r[3]=='exact' and r[4] for r in rows)):
                        data.append(dict(start=start,end=ts,repo=directory,env=tuple(rows[0][1:3]),ctx=rows[0][5] or 0,
                                         text=text.strip(),tokens=sum(r[4] for r in rows),seconds=(ts-start)/1000))
                start = None
    db.close()
    return sorted(data,key=lambda r:r['start'])


GROUPS = {
    'commit': [1796107990088,1796284951125,1796366847115,1796371163930,1796378057455,
               1796446808767,1796873708142,1796973697383,1797077697586,
               1797336530001,1797934841162,1797938085773,1798443546836,1798446731741],
    'push': [1795882988374,1796025345288,1796205420531,1796365636864,1796378083469,
             1796537010875,1796973767273,1796982432020,1797075743759,
             1797239830633,1797591194347,1798450299863,1798451379298,1798515408319],
}


def fit(data):
    # Ridge regression on log usage. Control for prompt intent, size and starting context.
    cutoff = min(ids[9] for ids in GROUPS.values())
    history = [r for r in data if r['end'] < cutoff]
    baseline = Counter(r['env'] for r in history).most_common(1)[0][0]
    def features(r):
        t = r['text'].lower()
        intent = next((i for i,p in enumerate(['push|推送','提交|commit','分析|看看|检查|查询',
                       '实现|修改|增加|修复','测试|部署|启动']) if re.search(p,t)), -1)
        return [r['env'], ('intent',intent), ('prompt',len(t).bit_length()),
                ('ctx',r['ctx'].bit_length()), ('repo',r['repo'])]
    design = [features(r) for r in history]
    coefficients = defaultdict(list)
    for label in ('seconds','tokens'):
        y = [math.log(r[label]) for r in history]
        w = Counter()
        for _ in range(80):
            intercept = mean(v-sum(w[k] for k in xs) for v,xs in zip(y,design))
            for col in range(5):
                totals, counts = Counter(), Counter()
                for v,xs in zip(y,design):
                    k = xs[col]
                    totals[k] += v-intercept-sum(w[j] for j in xs)+w[k]
                    counts[k] += 1
                for k in totals:
                    w[k] = totals[k]/(counts[k]+10)
        for env in {r['env'] for r in history}:
            coefficients[env].append(round(math.exp(w[env]-w[baseline]),3))
    return dict(coefficients)


def summary(directory):
    root = Path(directory)
    names = subprocess.check_output(['git','-C',directory,'ls-files','-z'],timeout=4).decode().split('\0')
    files = [Path(n) for n in names if n and not set(Path(n).parts)&{'vendor','dist','node_modules','build','target'}]
    loc, dirs, langs = 0, Counter(), Counter()
    for f in files:
        dirs[f.parts[0] if len(f.parts)>1 else '.'] += 1
        if f.suffix not in '.ts .tsx .js .jsx .vue .py .go .java .kt .rs .c .cpp .h .sh .swift .dart .html .css .rb .lua .php'.split():
            continue
        p = root/f
        if p.is_file() and p.resolve().is_relative_to(root) and not p.is_symlink() and p.stat().st_size<1000000:
            langs[f.suffix] += 1
            with p.open('rb') as src:
                loc += sum(1 for _ in src)
    return [len(files),loc,langs.most_common(2),dirs.most_common(4)]


def prepare():
    data = tasks()
    by_id = {r['start']:r for r in data}
    coeff = fit(data)
    summaries = {}
    groups = {}
    for name, ids in GROUPS.items():
        rows = groups[name] = []
        for i,ts in enumerate(ids):
            r = by_id[ts]
            assert re.fullmatch(r'[\u4e00-\u9fff ，。push]+',r['text']) and len(r['text'])<25
            if i<9:
                assert r['end'] < ids[9]
            path = r['repo']
            if path not in summaries:
                summaries[path] = summary(path)
            row = dict(prompt=r['text'],repo=summaries[path],kind=name,chars=r['ctx'],
                       names=r['env'],coeff=coeff[r['env']])
            if i<9:
                row.update(tokens=r['tokens'],seconds=round(r['seconds'],1))
            rows.append(row)
    return groups


if __name__ == '__main__':
    print(json.dumps(prepare(),ensure_ascii=False))
