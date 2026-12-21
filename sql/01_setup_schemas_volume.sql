-- The existing Free Edition workspace uses the `workspace` catalog.
USE CATALOG workspace;

-- If your workspace allows additional catalogs, you can create and use one instead:
-- CREATE CATALOG IF NOT EXISTS portfolio_dev;
-- USE CATALOG portfolio_dev;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE VOLUME IF NOT EXISTS bronze.raw_landing;