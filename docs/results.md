\## Result: crash test x3, 4 workers, 500 jobs   date: 11 Dec

Question: do jobs survive random worker kills with no duplicate effects?

Setup: commit <git rev-parse --short HEAD>, my laptop, one random worker killed per second

Number: 3 runs, 44/44/45 kills, 500/500 succeeded each, 500 effects, max attempts 2 each

Limits: jobs are tiny, so few kills land mid-job; the duplicate check is also backed by a UNIQUE constraint

