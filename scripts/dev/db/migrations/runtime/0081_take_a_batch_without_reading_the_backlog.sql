-- Take the next results to show without reading all that wait. The function numbered every waiting result of a partition
-- and then kept the first few, so each batch took longer the further the views were behind. It now reads as many as it
-- may take, and one more to see whether the last of them has a duplicate.
DO $migration$
DECLARE
  change RECORD;
  definition TEXT := pg_get_functiondef(
    'runtime.runtime_project_canonical_command_outcomes(text,integer,integer[],boolean,text,bigint)'::regprocedure);
BEGIN
  FOR change IN SELECT * FROM (VALUES
($old$    FROM runtime.canonical_command_outcomes canonical
    JOIN selected_partitions selected
      ON selected.partition_id = canonical.partition_id
    LEFT JOIN runtime.projection_watermarks watermark
      ON watermark.projection_name = p_projection_name
     AND watermark.partition_id = canonical.partition_id
    WHERE canonical.command_type IN ('SubmitOrder', 'ModifyOrder', 'CancelOrder')
      AND canonical.stream_sequence > COALESCE(watermark.last_partition_seq, 0)
      AND (p_event_stream IS NULL OR canonical.event_stream = p_event_stream)
  ),$old$,
$new$    FROM selected_partitions selected
    LEFT JOIN runtime.projection_watermarks watermark
      ON watermark.projection_name = p_projection_name
     AND watermark.partition_id = selected.partition_id
    CROSS JOIN LATERAL (
      SELECT *
      FROM runtime.canonical_command_outcomes waiting
      WHERE waiting.partition_id = selected.partition_id
        AND waiting.command_type IN ('SubmitOrder', 'ModifyOrder', 'CancelOrder')
        AND waiting.stream_sequence > COALESCE(watermark.last_partition_seq, 0)
        AND (p_event_stream IS NULL OR waiting.event_stream = p_event_stream)
      ORDER BY waiting.stream_sequence
      LIMIT (SELECT per_partition_limit + 1 FROM partition_budget)
    ) canonical
  ),$new$)
  ) AS changes(old_text, new_text)
  LOOP
    IF position(change.old_text IN definition) = 0 THEN
      RAISE EXCEPTION 'runtime_project_canonical_command_outcomes has not the lines this migration changes';
    END IF;
    definition := replace(definition, change.old_text, change.new_text);
  END LOOP;
  EXECUTE definition;
END;
$migration$;
