"""Watch late reversals arrive locally, with durable offsets between batches."""
import argparse
from pathlib import Path
import time
from generate import generate
from pipeline import connect, ingest


def replay(root, delay):
    generate(root,10000,500)
    db = connect(root)
    ingest(db,root/'payments.jsonl')
    feed = root/'arrivals.jsonl'
    feed.touch()
    with (root/'late.jsonl').open('rb') as source,feed.open('ab') as out:
        lines = source.readlines()
        for i in range(0,len(lines),10):
            out.writelines(lines[i:i+10])
            out.flush()
            ingest(db,feed)
            n = db.execute("SELECT count(*) FROM recon WHERE result!='matched'").fetchone()[0]
            print(f"Reversals received {min(i+10,len(lines)):3} | Open exceptions {n}",flush=True)
            time.sleep(delay)
    db.close()


if __name__ == '__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--out',type=Path,default=Path('demo'))
    p.add_argument('--delay',type=float,default=1)
    a=p.parse_args()
    replay(a.out,a.delay)
