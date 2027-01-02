-- Fills the columns that hold a time, id or number as its own type. They are for sorting, sums and indexes; the text
-- columns are what was received and what the API answers with.
CREATE OR REPLACE FUNCTION runtime.canonical_venue_event_batches_set_typed_facts()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
  NEW.created_at_ts := CASE
    WHEN NEW.created_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$' THEN NEW.created_at::TIMESTAMPTZ
    ELSE NULL
  END;

  RETURN NEW;
END;
$function$;

CREATE OR REPLACE TRIGGER canonical_venue_event_batches_set_typed_facts BEFORE INSERT OR UPDATE OF created_at
  ON runtime.canonical_venue_event_batches
  FOR EACH ROW EXECUTE FUNCTION runtime.canonical_venue_event_batches_set_typed_facts();
