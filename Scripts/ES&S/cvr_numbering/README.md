# ES&S CVR numbering vs. audit logs

Scripts behind `Reports/ESS_CVR_Numbering_Review.html` (2026-12-21). Run them from a work folder;
they read and write the relative folders `ev/` (parsed audit logs) and `cvr/` (CVR numbers).

1. `python audparse.py <Election Audit Events Report.pdf> ev/<name>.tsv` — every event, oldest first.
2. `python cvrread.py cvr/<name>.tsv <CVR files...>` — "Cast Vote Record" number and Batch, in file order.
3. `python gaps.py` — highest number, records, missing numbers and gap sizes for each `cvr/*.tsv`.
4. `python predict.py <name>...` — skipped batch IDs in the counting session and the CVR number
   each would take if sheets are numbered in batch-ID order (exact for single-sheet, one-station loads).
5. `python skipcorr2.py <name>...` — events between the commits on either side of each run of
   skipped batch IDs (backups, closes, stopped/failed loads, media clears, ...).
6. `python backups.py <name>...` — backups before, during and after the counting session.

`session.py` holds the shared parsing: batch commits (`Committing new|Machine Deleted Batch … ID k
Number of Ballots n`), full clears, and `Commit cvr - N. Ballot id - M batch id - K` links. The
counting session is the clear-to-clear session with the most logged ballots.
