-- Fills the columns that hold a time, id or number as its own type. They are for sorting, sums and indexes; the text
-- columns are what was received and what the API answers with.
CREATE OR REPLACE FUNCTION runtime.canonical_command_outcomes_set_typed_facts()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
DECLARE
  v_occurred_at TEXT;
BEGIN
  v_occurred_at := COALESCE(
    NULLIF(NEW.result_payload #>> '{accepted,occurredAt}', ''),
    NULLIF(NEW.result_payload #>> '{rejected,occurredAt}', '')
  );

  NEW.occurred_at_ts := CASE
    WHEN v_occurred_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$' THEN v_occurred_at::TIMESTAMPTZ
    ELSE NULL
  END;

  RETURN NEW;
END;
$function$;

CREATE OR REPLACE TRIGGER canonical_command_outcomes_set_typed_facts BEFORE INSERT OR UPDATE OF result_payload
  ON runtime.canonical_command_outcomes
  FOR EACH ROW EXECUTE FUNCTION runtime.canonical_command_outcomes_set_typed_facts();
