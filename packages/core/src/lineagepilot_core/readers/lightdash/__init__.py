"""The Lightdash reader (Phase 9, task 9.5; design_next_phase section 7.1).

- ``discovery``: where the charts, dashboards and virtual views ``lightdash download`` writes are.
- ``content``: what each chart and dashboard names, in the child process.
- ``tables``: Lightdash's tables, dimensions and metrics, from the dbt graph's ``meta``.
- ``scan``, ``link`` and ``reader``: one read in the child process, what it adds to the graph, and
  the reader behind the contract.
"""
