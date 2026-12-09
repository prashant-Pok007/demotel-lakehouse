%sql
SELECT 'cdr' AS table_name, COUNT(*) AS row_count FROM demotel_dev.bronze.cdr
UNION ALL SELECT 'customers', COUNT(*) FROM demotel_dev.bronze.customers
UNION ALL SELECT 'tickets',   COUNT(*) FROM demotel_dev.bronze.tickets
UNION ALL SELECT 'towers',    COUNT(*) FROM demotel_dev.bronze.towers
UNION ALL SELECT 'plans',     COUNT(*) FROM demotel_dev.bronze.plans
UNION ALL SELECT 'invoices',  COUNT(*) FROM demotel_dev.bronze.invoices;