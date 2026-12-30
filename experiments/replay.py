"""Local TUI replay. No writes to either database; no network requests."""
import argparse
import json
import os
import re
import sqlite3
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
HOME = Path(os.getenv('XDG_DATA_HOME', Path.home()/'.local/share'))


def clean(text):
    text = re.sub(r'(?i)(?:bearer|password|api[_-]?key|secret|token|密钥|密码)\s*[:=]?\s*\S+', '[redacted]', text)
    return re.sub(r'https?://\S+|[A-Za-z0-9_+/=-]{25,}', '[redacted]', text)


def sample():
    db = sqlite3.connect((HOME/'opencode/opencode.db').as_uri()+'?mode=ro', uri=True)
    tasks = []
    for sid, in db.execute('''SELECT id FROM session_v2 WHERE directory=? AND parent_id IS NULL
                            AND fork_session_id IS NULL''', (str(ROOT),)):
        history, active = [], None
        for kind, raw in db.execute('''SELECT type,data FROM session_message WHERE session_id=?
              AND type IN ('user','assistant','idle') AND time_created<unixepoch('2026-12-30')*1000
              ORDER BY seq''', (sid,)):
            msg = json.loads(raw)
            if kind == 'user':
                start = msg['time']['created']
                prompt = clean(msg['text'])
                active = (sid, start, prompt, history[-2:]) if active is None else False
                history.append(prompt[:160])
                steps = 0
            elif kind == 'assistant' and active:
                if not steps:
                    model = msg['model']
                    info = (model['providerID'], model['id'], msg['agent'])
                steps += 1
            elif kind == 'idle':
                if active and steps and msg['outcome']=='succeeded' and 15 <= len(prompt) <= 600:
                    tasks.append((*active, info, steps, msg['time']['created']))
                active = None
    db.close()
    return sorted(tasks, key=lambda t:t[1])[-10:]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--score', nargs=10, type=int, metavar='SECONDS')
    args = parser.parse_args()
    tasks = sample()
    if not args.score:
        for i, (_, _, text, prior, info, *_) in enumerate(tasks, 1):
            print(i, info, json.dumps([prior, text], ensure_ascii=False))
        return
    budget = sqlite3.connect((HOME/'opencode-budget/budget.db').as_uri()+'?mode=ro',uri=True)
    actual = []
    for i,(sid, start, _, _, _, steps, end) in enumerate(tasks,1):
        n, = budget.execute("SELECT count(*) FROM steps WHERE session_id=? AND ts BETWEEN ? AND ? AND kind='primary'",(sid,start,end)).fetchone()
        actual.append((end-start)/1000)
        print(i, round(actual[-1],1), 's; assistant:', steps, 'budget:', n)
    ratios = [p/y for p,y in zip(args.score, actual, strict=True)]
    print('MAE', round(sum(abs(p-y) for p,y in zip(args.score,actual))/len(actual),1),
          'median factor', round(median(max(r,1/r) for r in ratios),2),
          'within 2x', sum(.5<=r<=2 for r in ratios), 'under 3x', sum(r<1/3 for r in ratios),
          'over 3x', sum(r>3 for r in ratios))


if __name__ == '__main__':
    main()
