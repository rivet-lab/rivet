- **A live run in another container keeps its lease.** Two containers with one host name (`network_mode: host`,
  `hostNetwork: true`, or the same `hostname:`) and one PostgreSQL state: the second run looked for the first
  run's process in its own container, did not find it, took the lease and exported beside it. Both could exit 0
  with every row in the folder twice. **Now** the second run waits up to `--lock-wait`, as it does for a run on
  another host. A run that died in another container frees its lease within 30 seconds; a restart in the same
  container, or on the same host outside containers, still starts at once. Right after the upgrade, the lease
  of a killed run of an older release also takes up to 30 seconds to become free.
