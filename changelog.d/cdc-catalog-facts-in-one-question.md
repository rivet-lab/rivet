- **PostgreSQL CDC asked the server's catalog about every captured table on its own.** A run read the
  column types, the column marks and the primary key of each table with separate questions, most of
  them in two round trips, so a run of many tables over a slow link spent most of its time waiting.
  **Now** one question answers for all captured tables, and a question is one round trip: a quiet run
  of 20 tables sends 48 statements instead of 278, and over a link of 40 ms it takes 2.7 s instead of
  18.5 s. What is delivered is unchanged. **What to do:** nothing.
