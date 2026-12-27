- **The MCP tool `mysql_key_metrics` failed on every MySQL 8 server**
  (`Unknown table 'GLOBAL_STATUS' in information_schema`). **Now** it reads the counters with
  `SHOW GLOBAL STATUS`, which every MySQL version answers. **What to do:** nothing.
