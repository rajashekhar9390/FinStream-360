import tempfile
import unittest
import sqlite3
from pathlib import Path
from generate import generate
from pipeline import connect, ingest, snapshot


class Bank(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)/"data"
        generate(root, 1100, 50)
        self.db = connect(root)
        self.addCleanup(self.db.close)
        self.path = root/'payments.jsonl'
        self.late = root/'late.jsonl'

    def scalar(self, sql):
        return self.db.execute(sql).fetchone()[0]

    def test_replay(self):
        ingest(self.db,self.path)
        ingest(self.db,self.path)
        self.assertEqual(self.scalar("SELECT count(*) FROM bronze"),1115)
        self.assertEqual(self.scalar("SELECT count(*) FROM rejects"),4)
        self.assertEqual(self.scalar("SELECT count(*) FROM payments"),1100)

    def test_out_of_order(self):
        ingest(self.db,self.late)
        ingest(self.db,self.path)
        self.assertEqual(self.scalar("SELECT status FROM payments WHERE txn=71"),'REVERSED')
        self.assertEqual([sum(row[i] for row in snapshot(self.db)) for i in (5,6,7)],[1,2,1])

    def test_recovery(self):
        self.db.execute("CREATE TRIGGER stop BEFORE INSERT ON offsets BEGIN SELECT raise(ABORT,'fail'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            ingest(self.db,self.path)
        self.assertEqual(self.scalar('SELECT count(*) FROM bronze'),0)
        self.db.execute('DROP TRIGGER stop')
        ingest(self.db,self.path)
        self.assertEqual(self.scalar('SELECT count(*) FROM payments'),1100)

    def test_history(self):
        self.assertEqual(self.scalar("SELECT segment FROM customers WHERE customer=5 AND since<='2026-01-16' AND until_day>'2026-01-16'"),'PLUS')
        ingest(self.db,self.path)
        self.assertEqual(self.scalar('SELECT sum(volume) FROM branch_volume'),self.scalar("SELECT count(*) FROM payments WHERE status='POSTED'"))

    def test_partial_line(self):
        self.path.write_bytes(b'bad')
        ingest(self.db,self.path)
        self.assertEqual(self.scalar("SELECT count(*) FROM rejects"),0)
        self.path.write_bytes(b'bad\n')
        ingest(self.db,self.path)
        self.assertEqual(self.scalar("SELECT count(*) FROM rejects"),1)
