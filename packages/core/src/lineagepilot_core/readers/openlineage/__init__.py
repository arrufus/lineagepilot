"""OpenLineage, Phase 11's reader of event files: what each job reads and writes, as its run events
show it or its job events declare it (task 11.6, design_next_phase section 7.1, Phase 11's mapping
note).

``discovery`` finds the files D-ah names, ``events`` reads one file's events, ``naming`` is each
platform's dataset naming at the pin, ``scan`` is one read as JSON, and ``link`` puts it into a
graph, with an Airflow job's datasets on the Airflow reader's task (D-ai). ``reader`` is the reader,
behind the contract. Nothing in a file is ever run, and a URL in one is data, never fetched."""
