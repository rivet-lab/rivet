- **A part over `destination.oneshot_budget_mb` was uploaded one small piece at a time.** On a store with a
  50 ms round trip a 151 MB file took 35.4 s to Azure and 4.9 s to S3, since every version with cloud
  destinations. **Now** several 5 MB pieces are on their way at once: 4.0 s and 3.5 s. The pieces may hold half of
  `oneshot_budget_mb` on top of it, so a run with such parts uses up to 32 MB more memory by default. **What to
  do:** nothing. `oneshot_budget_mb: 0` sends one piece after another, as before.
