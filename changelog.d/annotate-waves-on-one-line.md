- **`rivet plan --annotate-waves` skipped an export written on one line.** For `- { name: orders, ... }` it
  wrote no `wave:` or `parallel_safe:`, warned and exited 0, so `rivet apply` ran the export without the
  schedule. **Now** the fields are written inside the braces, and the warning for an export it still
  cannot find says how to write it. **What to do:** run `rivet plan --annotate-waves` again.
