---
kernelspec:
  name: labbook
  display_name: Python (labbook)
  language: python
title: Every run
---

```{code-cell} ipython3
:tags: [remove-cell]

from labbook import q, table, meta
```

Every run labbook found, newest first. Superseded and excluded runs are listed here but left out
of the other pages, which read `canonical_runs`. A run's raw files are in the archive and its
bucket (`lab restore -r RUN_ID` brings them back); its rows are in the database either way.

```{code-cell} ipython3
:label: run-catalog
:tags: [remove-input]
:class: col-page-right

promoted = "".join(f', "{c}"' for c in meta()["promoted"])
table(q(f"""
    SELECT run_id, status, coalesce(mark, '') AS mark, campaigns, tags,
           strftime(started_at, '%Y-%m-%d %H:%M') AS started,
           left(git_sha, 10) || CASE WHEN git_dirty THEN '*' ELSE '' END AS git{promoted}
    FROM runs ORDER BY started_at DESC NULLS LAST"""))
```
