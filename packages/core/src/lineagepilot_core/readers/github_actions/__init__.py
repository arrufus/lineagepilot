"""The GitHub Actions reader (task 10.8, design_next_phase section 7.1): the workflows in
``.github/workflows``, the jobs whose steps run dbt, and the nodes they run.

``discovery`` finds the workflow files, ``documents`` reads them and the files they call,
``environment`` has what ``env:`` sets, ``steps`` reads a job's steps, ``workflows`` a workflow and
its jobs, ``scan`` is one read as JSON, and ``link`` puts it into a graph. ``reader`` is the
reader, behind the contract."""
