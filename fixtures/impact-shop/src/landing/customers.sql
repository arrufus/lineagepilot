-- Each customer as the shop last sent it
CREATE TEMPORARY VIEW customer_files AS
SELECT * FROM STREAM read_files('${landing_zone}/customers', format => 'csv');

CREATE OR REFRESH STREAMING TABLE raw_customers (
  CONSTRAINT has_an_id EXPECT (id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'The shop''s customers'
AS SELECT * FROM STREAM(customer_files);
