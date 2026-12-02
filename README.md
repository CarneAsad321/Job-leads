# job-leads

Daily job-lead harvester. A GitHub Action runs `harvest.py` every morning (~4 AM Central).
It reads public job-board feeds (Greenhouse, Lever, Ashby, SmartRecruiters, Workday, Amazon) for the companies
in `companies.txt`, keeps entry-level business roles (ops, product, marketing, sales, recruiting) in the target
regions posted in the last 10 days, and writes:

- `data/leads.json` / `data/leads.csv`: the leads, newest first
- `data/run_log.json`: counts, funnel, and companies whose job board could not be found
- `data/ats_cache.json`: which job board each company uses

Regions: SF Bay Area and about 2-3 hours around it (incl. Sacramento, Santa Cruz, Monterey, Napa/Sonoma),
LA and about 2-3 hours around it (OC, Inland Empire, Ventura, Santa Barbara, SLO, San Diego), NYC, Remote-US.
Central Valley cities are excluded.

To add companies, add a line to `companies.txt`. To run now: Actions tab > harvest-job-leads > Run workflow.
Read-only: it never applies to anything.
