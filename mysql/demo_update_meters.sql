-- Demo step "Sqoop incremental import": change the metadata of two meters.
-- updated_at moves forward automatically (ON UPDATE CURRENT_TIMESTAMP), so the next
-- `sqoop job --exec imp_meters` re-imports only these two rows (--incremental lastmodified).
USE energy_db;
UPDATE meters SET status = 'MAINTENANCE' WHERE meter_id IN ('MTR000002', 'MTR000003');
SELECT meter_num, meter_id, status, updated_at FROM meters WHERE meter_id IN ('MTR000002', 'MTR000003');
SELECT COUNT(*) AS meters_unchanged FROM meters WHERE status = 'ACTIVE';
