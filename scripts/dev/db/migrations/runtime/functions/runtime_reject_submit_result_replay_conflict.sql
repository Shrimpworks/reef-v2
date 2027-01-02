-- Called inside an INSERT ... ON CONFLICT when a stored result of a command is sent again with different contents.
CREATE OR REPLACE FUNCTION runtime.runtime_reject_submit_result_replay_conflict(p_command_id text)
 RETURNS text
 LANGUAGE plpgsql
AS $function$
BEGIN
  RAISE EXCEPTION 'submit result replay conflict for existing command_id %', p_command_id
    USING ERRCODE = '23505';
END;
$function$;
