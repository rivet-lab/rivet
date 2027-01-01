- **A MongoDB CDC run stopped at a change event over 16 MB, also one of a collection no export
  names, and every later run stopped at the same event.** rivet asked the server for the events of
  the whole database with both images of a document and the changed fields, so one update that set a
  9 MB field was enough. **Now** it asks for the captured collections only and for one image of the
  document, so any document MongoDB can store passes. Checked on MongoDB 4.4, 5.0, 6.0, 7.0 and 8.0.
  **What to do:** nothing; a run that stops at such an event now reads past it from its checkpoint,
  and a checkpoint that stands on an event of a collection no longer read still resumes.
