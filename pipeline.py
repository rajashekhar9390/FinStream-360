"""Single-writer reference pipeline. Input files are append-only."""
import csv
import json
import sqlite3
import sys
from pathlib import Path
from datetime import date
from generate import FIELDS, CHANNELS

BASE = Path(__file__).parent
UPSERT = """INSERT INTO payments VALUES(?,?,?,?,?,?,?)
 ON CONFLICT(txn) DO UPDATE SET status=excluded.status, version=excluded.version,
 paise=excluded.paise, channel=excluded.channel, day=excluded.day, customer=excluded.customer
 WHERE excluded.version>payments.version"""


def connect(root):
    db = sqlite3.connect(root/"bank.db")
    db.executescript((BASE/"model.sql").read_text())
    with db:
        for name, sql in [('changes','INSERT INTO changes VALUES(?,?,?,?)'),
                          ('statement','INSERT INTO statement VALUES(?,?)')]:
            if not db.execute(f'SELECT 1 FROM {name} LIMIT 1').fetchone():
                with (root/('customers.csv' if name=='changes' else 'statement.csv')).open() as f:
                    rows = csv.reader(f)
                    next(rows)
                    db.executemany(sql, rows)
    return db


def parse(line, known):
    obj = json.loads(line)
    if not isinstance(obj,dict):
        raise ValueError("invalid object")
    t,c,d,ch,a,s,v = row = tuple(obj[k] for k in FIELDS)
    if any(type(x) is not int or x <= 0 for x in (t,c,a,v)) or a>10**10:
        raise ValueError("invalid key, amount or version")
    if c not in known or ch not in CHANNELS or s not in ('POSTED','FAILED','REVERSED'):
        raise ValueError("unknown reference or status")
    if date.fromisoformat(d).isoformat()!=d or d<known[c]:
        raise ValueError("invalid business day")
    return row


def ingest(db, path, size=10000):
    known = dict(db.execute("SELECT customer,min(since) FROM changes GROUP BY customer"))
    pos = db.execute("SELECT position FROM offsets WHERE feed=?", (path.name,)).fetchone()
    with path.open("rb") as f:
        if pos:
            if pos[0]>path.stat().st_size:
                raise ValueError("truncated input")
            f.seek(pos[0])
        while True:
            raw, good, bad = [], [], []
            for _ in range(size):
                b = f.readline()
                if not b.endswith(b'\n'):
                    f.seek(-len(b),1)
                    break
                line = b.decode().strip()
                raw.append((line,))
                try:
                    good.append(parse(line, known))
                except (ValueError,TypeError,KeyError) as exc:
                    bad.append((line,str(exc)))
            if not raw:
                return
            with db:
                db.executemany("INSERT INTO bronze VALUES(?)",raw)
                db.executemany("INSERT INTO rejects VALUES(?,?)",bad)
                db.executemany(UPSERT,good)
                db.execute("INSERT OR REPLACE INTO offsets VALUES(?,?)",(path.name,f.tell()))


def snapshot(db):
    return list(db.execute("""SELECT day,channel,count(*),sum(paise),sum(settled),
        sum(result='missing'),sum(result='different'),sum(result='unexpected'),
        sum(abs(paise-settled)) FROM recon GROUP BY day,channel ORDER BY day,channel"""))


def run(root):
    db = connect(root)
    ingest(db,root/'payments.jsonl')
    initial = root/'before.json'
    if not initial.exists():
        initial.write_text(json.dumps(snapshot(db)))
    ingest(db,root/'late.jsonl')
    after = snapshot(db)
    report = {name:db.execute('SELECT count(*) FROM '+name).fetchone()[0]
              for name in ('bronze','rejects','payments','statement')}
    report.update(dict(db.execute("SELECT status,count(*) FROM payments GROUP BY status")))
    report['exceptions'] = sum(sum(r[5:8]) for r in after)
    report['initial_exceptions'] = sum(sum(r[5:8]) for r in json.loads(initial.read_text()))
    print(json.dumps(report,indent=2))
    for name,query in [('exceptions',"SELECT * FROM recon WHERE result!='matched'"),
                       ('branches','SELECT * FROM branch_volume')]:
        cur = db.execute(query)
        with (root/(name+'.csv')).open('w',newline='') as f:
            w=csv.writer(f)
            w.writerow([col[0] for col in cur.description])
            w.writerows(cur)
    data = dict(before=json.loads(initial.read_text()),after=after,report=report)
    (root/'results.json').write_text(json.dumps(data,separators=(',',':')))
    db.close()


if __name__=='__main__':
    run(Path(sys.argv[1] if len(sys.argv)>1 else 'run'))
