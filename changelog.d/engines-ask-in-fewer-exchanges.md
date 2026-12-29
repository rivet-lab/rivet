- **The questions an export asks its source took more exchanges than they needed.** A question cost up to five
  on PostgreSQL, one session setting each cost one on Oracle, a ping went ahead of every MySQL question, and each page of
  a MongoDB read asked for the first and the last `_id` again. **Now** a question is one exchange, settings
  are sent together, a MySQL connection that answered within the last second is not pinged, and the span of the `_id` is
  asked once an export. 20 small tables take 233 requests instead of 530 on PostgreSQL, 174 instead of 275 on MySQL, 171
  instead of 215 on SQL Server, 128 instead of 235 on Oracle, 149 instead of 209 on MongoDB. Values, file types and the
  recorded server settings stay the same. **What to do:** nothing.
