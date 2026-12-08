EXECUTE STATEMENT SET
BEGIN
  INSERT INTO `ticket_triage`
  SELECT `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`, `severity`, `reason`, `raw_response`
  FROM `ticket_verdicts` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE `severity` IS DISTINCT FROM 'LOW';

  INSERT INTO `ticket_backlog`
  SELECT `event_time`, `ticket_id`, `source`, `service_name`, `priority`, `subject`, `description`, `severity`, `reason`, `raw_response`
  FROM `ticket_verdicts` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
  WHERE `severity` = 'LOW';
END;
