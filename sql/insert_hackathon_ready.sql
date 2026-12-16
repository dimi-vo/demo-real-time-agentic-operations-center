-- The setup check's one record, into hackathon_ready (sql/hackathon_ready.sql).
-- `uv run create-statements` runs this INSERT once, right after creating the table, in every
-- environment.
-- It is bounded: it writes the row and completes. `uv run validate-setup` and `uv run dashboard
-- --validate-setup` read the record back.

INSERT INTO `hackathon_ready` VALUES ('OK', 'If you can read this you are ready for the hackathon');
