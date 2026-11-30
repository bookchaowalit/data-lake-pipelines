# Jobs pay × growth — quadrant page on the jobs BI site

Owner request 2026-11-29: a "pay × growth" chart like the public BLS quadrant posters (median pay on one axis,
job growth on the other), built from our own jobs Gold instead of BLS projections.

## What it does

- **Staging view `stg_job_postings_role`**: one row per posting with `role_family` and `level` from the title.
  The rules moved here unchanged from `jobs_salary_bands`, which now joins this view, so the two marts can never
  disagree on a family.
- **Mart `jobs_pay_growth`** (Gold, jobs marts): one row per role family (every level) with
  - `postings_28d`: postings dated in the 28 days ending on the newest capture date (as `jobs_salary_bands`);
  - `postings_prev_28d`: postings in the 28 days before those;
  - `open_to_thailand_28d`: how many of `postings_28d` are open to Thailand (access thailand, apac, worldwide);
  - `with_salary` and `salary_p50`: salaried postings and their median annual USD over the 56 days (salary rules:
    `stg_job_postings_access`).
  Growth is not stored: the page computes it from the two counts, so the floors below stay a display choice.
- **Page `/pay-growth/`** on jobs-insights: an SVG scatter, y = median advertised USD salary, x = growth in
  postings **against all postings**: `(1 + family growth) / (1 + all-postings growth) - 1`, each growth being the
  last 28 days against the 28 before. 0% means the family keeps its share of postings. Raw growth is not plotted
  because it mostly follows how many postings the boards carry: on 2026-11-29 all postings were +227% and every
  family sat between +175% and +351% (scraper fixes in early November, and older postings drop off the boards).
  One dot per named family (not "other") with at least 20 postings in the earlier window and 10 salaries; dashed
  lines at 0% (labelled with the raw all-postings growth) and at the median of the plotted families' medians make
  the four quadrants. Dots of families with at least 10% of recent postings open to Thailand are green. Labels
  avoid dots and each other (estimated widths). A table under the chart lists every family with salary, growth
  against all postings, raw growth, both counts and the open share, "—" where a floor is not met.
- A Gold from before the mart existed still builds the site; the page then says the mart is missing.
  The mart is not on the MotherDuck export list.

## Limits

- Growth is 4 weeks against 4 weeks of board postings, not a 10-year employment projection. Comparing each
  family with all postings cancels volume swings that hit every family alike, not ones that hit one board whose
  mix of roles differs.
- Salaries are mostly US-restricted postings (see `jobs-salary-bands.md`): the y axis is a USD market reference,
  not Thai pay.
- Titles are a rough role signal and the keyword-driven boards are a sample.

## Thai version

`/thai-pay-growth/` draws the same chart from the NSO Labour Force Survey (industries, baht):
see `jobs-thai-pay-growth.md`. Both pages share the chart code; since 2026-11-30 a label never sits on a
reference line, a leader never crosses a dot, another label or another leader, and the nearest free spot wins.
