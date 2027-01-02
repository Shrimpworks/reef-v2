-- Whether the instrument, the participant and the account exist, and whether the account belongs to the participant.
CREATE OR REPLACE FUNCTION runtime.runtime_validate_reference_data(
  p_instrument_id text,
  p_participant_id text,
  p_account_id text
)
 RETURNS TABLE(instrument_exists boolean, participant_exists boolean, account_exists boolean, account_belongs_to_participant boolean)
 LANGUAGE sql
 STABLE
AS $function$
  SELECT
    EXISTS(SELECT 1 FROM runtime.reference_instruments WHERE instrument_id = p_instrument_id),
    EXISTS(SELECT 1 FROM runtime.reference_participants WHERE participant_id = p_participant_id),
    EXISTS(SELECT 1 FROM runtime.reference_accounts WHERE account_id = p_account_id),
    EXISTS(SELECT 1 FROM runtime.reference_accounts WHERE account_id = p_account_id AND participant_id = p_participant_id)
$function$;
