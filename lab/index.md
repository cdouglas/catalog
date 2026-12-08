---
kernelspec:
  name: labbook
  display_name: Python (labbook)
  language: python
title: fileio-catalog results
---

```{code-cell} ipython3
:tags: [remove-cell]

from labbook import q, table, meta, data_version
```

This lab holds fileio-catalog's own measurements: the contention bench (N writers on one catalog
object, `contention`), the ingest benchmark (a captured or generated log replayed with no
storage, `ingest`), and the paper's u1 (replay by stage as the catalog grows,
[its page](pages/u1.md)). The paper's other experiments are catalog-bench's lab.

Most of these campaigns ran in late October 2026 on the code of the time, before tail reads, the
committed set's and old snapshots' paging, and compaction after the commit; their pages are
under "October 2026", kept as a record. Raw results are retired to the lab's bucket
(`lab restore -r RUN_ID`); every run's rows are in the database.

```{code-cell} ipython3
:label: campaigns
:tags: [remove-input]
:class: col-page-right

table(q("""
    SELECT c.campaign, coalesce(t.root, c.campaign) AS "group",
           CASE WHEN min(r.started_at)::DATE = max(r.started_at)::DATE
                THEN strftime(min(r.started_at), '%Y-%m-%d')
                ELSE strftime(min(r.started_at), '%Y-%m-%d') || ' to '
                     || strftime(max(r.started_at), '%m-%d') END AS ran,
           count(r.run_id) AS runs,
           count(r.run_id) FILTER (WHERE r.mark IS NOT NULL) AS marked,
           coalesce(c.finding, c.title) AS "what it measured, or found"
    FROM campaigns c
    LEFT JOIN campaign_tree t USING (campaign)
    LEFT JOIN campaign_runs cr USING (campaign)
    LEFT JOIN runs r USING (run_id)
    GROUP BY ALL HAVING count(r.run_id) > 0
    ORDER BY max(r.started_at) DESC, c.campaign"""),
      caption="Campaigns, newest first (`lab campaigns` shows them as a tree)")
```

```{code-cell} ipython3
:tags: [remove-input]

print(f"data version {data_version()}, ingested {meta()['ingested_at']}")
```
