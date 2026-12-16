"""Databricks Asset Bundles (Phase 10), as the mapping note says (design_next_phase section 7.1).

Task 10.4 reads a bundle as the Databricks CLI 1.28.0 loads it with no ``-t``: its root file, the
files it includes, the target the CLI would choose, merged over the rest, and its name for IDs.
Task 10.5 reads its jobs and their tasks into the graph (``jobs``, ``link``), and task 10.6 its
Spark Declarative Pipelines' SQL (``pipelines``, ``pipeline_sql``). Task 10.7 reads their Python
(``pipeline_python``), through the evaluator every reader of Python shares.
"""
