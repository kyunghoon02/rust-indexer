-- Account for the dashboard. Can read every table and change none.
-- Runs only when the database is first created.
CREATE ROLE dashboard LOGIN PASSWORD 'dashboard' IN ROLE pg_read_all_data;
