IF DB_ID('rivet') IS NULL CREATE DATABASE rivet;
GO
EXEC sp_configure 'show advanced options', 1;
RECONFIGURE;
EXEC sp_configure 'max server memory (MB)', 768;
RECONFIGURE;
GO
