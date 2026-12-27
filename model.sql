CREATE TABLE IF NOT EXISTS bronze(payload TEXT);
CREATE TABLE IF NOT EXISTS rejects(payload TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS payments(txn INTEGER PRIMARY KEY, customer INTEGER, day TEXT,
 channel TEXT, paise INTEGER, status TEXT, version INTEGER);
CREATE TABLE IF NOT EXISTS statement(txn INTEGER PRIMARY KEY, settled INTEGER);
CREATE TABLE IF NOT EXISTS changes(customer INTEGER, since TEXT, branch INTEGER, segment TEXT,
 PRIMARY KEY(customer,since));
CREATE TABLE IF NOT EXISTS offsets(feed TEXT PRIMARY KEY, position INTEGER);
CREATE VIEW IF NOT EXISTS customers AS
 SELECT *,lead(since,1,'9999-12-31') OVER(PARTITION BY customer ORDER BY since) until_day FROM changes;
CREATE VIEW IF NOT EXISTS branch_volume AS
 SELECT branch,segment,count(*) volume,sum(paise) paise FROM payments p JOIN customers c
 ON p.customer=c.customer AND p.day>=c.since AND p.day<c.until_day
 WHERE status='POSTED' GROUP BY branch,segment;
CREATE VIEW IF NOT EXISTS recon AS
 WITH expected AS (SELECT * FROM payments WHERE status='POSTED')
 SELECT p.txn,p.day,p.channel,p.paise,coalesce(s.settled,0) settled,
 CASE WHEN s.txn IS NULL THEN 'missing' WHEN p.paise<>s.settled THEN 'different' ELSE 'matched' END result
 FROM expected p LEFT JOIN statement s ON p.txn=s.txn
 UNION ALL
 SELECT s.txn,'unassigned','OTHER',0,s.settled,'unexpected'
 FROM statement s LEFT JOIN payments p ON s.txn=p.txn AND p.status='POSTED' WHERE p.txn IS NULL;
