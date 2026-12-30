import json
from pathlib import Path
from statistics import mean, median
from math import exp, log
from cases import GROUPS, tasks

data = tasks()
by_id = {r['start']:r for r in data}
keys = ('seconds','tokens')
truth = [[by_id[t][k] for k in keys] for ids in GROUPS.values() for t in ids[9:]]
pred = json.loads(Path(__file__).with_name('predictions.json').read_text())
pred['median'] = [[median(by_id[t][k] for t in ids[:9]) for k in keys]
                  for ids in GROUPS.values() for _ in range(5)]
print('actual', truth)
print('training rows', sum(r['end']<min(ids[9] for ids in GROUPS.values()) for r in data))
for name, values in pred.items():
    print(name,end=' ')
    for j in range(2):
        pairs = [(p[j], y[j]) for p,y in zip(values,truth,strict=True)]
        errors = [abs(log(p/y)) for p,y in pairs]
        print('MAE %.2f factor %.2f hits %d' % (mean(abs(p-y) for p,y in pairs),
              exp(mean(errors)),sum(e<=log(2) for e in errors)),end=' ')
    print()
