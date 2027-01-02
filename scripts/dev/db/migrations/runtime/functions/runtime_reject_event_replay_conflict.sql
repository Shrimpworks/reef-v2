-- Called inside an INSERT ... ON CONFLICT when a stored event is sent again with different contents.
CREATE OR REPLACE FUNCTION runtime.runtime_reject_event_replay_conflict(p_event_id text)
 RETURNS text
 LANGUAGE plpgsql
AS $function$
BEGIN
  RAISE EXCEPTION 'runtime event replay conflict for existing event_id %', p_event_id
    USING ERRCODE = '23505';
END;
$function$;
