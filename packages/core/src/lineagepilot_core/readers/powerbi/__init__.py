"""The Power BI reader (Phase 9, task 9.6; design_next_phase section 7.1).

- ``discovery``: where the semantic models of Power BI Projects are, as TMDL or ``model.bim``.
- ``tmdl`` and ``model``: a model's tables, columns, measures, partitions and shared expressions.
- ``m`` and ``m_sources``: a partition's Power Query M, parsed and followed step by step to the
  tables and columns it reads, never evaluated.
- ``dax``: the names a measure's or a calculated column's DAX reads.
- ``scan``, ``link`` and ``reader``: one read in the child process, what it adds to the graph, and
  the reader behind the contract.

Reports, PBIR and the legacy ``report.json``, are task 9.7's.
"""
