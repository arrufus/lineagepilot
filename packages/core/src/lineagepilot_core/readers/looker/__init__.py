"""The Looker reader (Phase 9, design_next_phase section 7.1).

- ``lookml``: the bounded LookML parser (task 9.1).
- ``discovery``, ``projects``, ``includes``, ``structure`` and ``liquid``: where the LookML is, its
  projects and constants, its includes, its extends and refinements, and Liquid (task 9.2).
- ``tables``: what each view's table, derived table or native derived table reads (task 9.3),
  and each derived table's columns (task 9.4).
- ``fields`` and ``dashboards``: what each field and each LookML dashboard reads (task 9.4).
  Dashboards (``*.dashboard.lookml``) are YAML, not LookML, and are read with ``safe_yaml``.
- ``scan``, ``link``, ``link_content`` and ``reader``: one read in the child process, what it adds
  to the graph (views; then fields, explores, dashboards and declared consumers), and the reader
  behind the contract.
"""
