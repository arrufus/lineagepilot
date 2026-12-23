"""The Meltano reader (task 11.5, design_next_phase section 7.1, Phase 11's mapping note): each
``meltano.yml`` in the workspace, the files its ``include_paths`` name and the lock files in its
``plugins/``; the jobs and schedules, the streams each block's extractor selects, the tables its
loader writes them to, and the dbt nodes a dbt utility's command runs.

``discovery`` finds the projects, ``project`` reads one as Meltano 4.4.1 does, with its environment
(D-ae) and each plugin's definition, ``hub`` is the Meltano Hub's definitions at the pin,
``streams`` has which streams an extractor selects and what stream maps do to them, ``naming`` the
five loaders' rules (D-ag), ``scan`` is one read as JSON, and ``link`` puts it into a graph.
``reader`` is the reader, behind the contract. Nothing in a project is ever run, and neither
``.env`` nor ``.meltano/`` is read."""
