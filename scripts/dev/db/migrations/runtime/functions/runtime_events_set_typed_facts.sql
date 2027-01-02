-- Fills the columns that hold a time, id or number as its own type. They are for sorting, sums and indexes; the text
-- columns are what was received and what the API answers with. Also copies the new size and price of a changed order
-- out of the payload, which the order views read.
CREATE OR REPLACE FUNCTION runtime.runtime_events_set_typed_facts()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
  NEW.event_id_uuid := CASE
    WHEN NEW.event_id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' THEN NEW.event_id::UUID
    ELSE NULL
  END;

  NEW.occurred_at_ts := CASE
    WHEN NEW.occurred_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$' THEN NEW.occurred_at::TIMESTAMPTZ
    ELSE NULL
  END;

  IF NEW.event_type = 'OrderModified' THEN
    NEW.modify_quantity_units := COALESCE(NULLIF(NEW.payload_json->>'quantityUnits', ''), NEW.modify_quantity_units, '');
    NEW.modify_limit_price := COALESCE(NULLIF(NEW.payload_json->>'limitPrice', ''), NEW.modify_limit_price, '');
  ELSE
    NEW.modify_quantity_units := '';
    NEW.modify_limit_price := '';
  END IF;

  RETURN NEW;
END;
$function$;

CREATE OR REPLACE TRIGGER runtime_events_set_typed_facts BEFORE INSERT OR UPDATE OF event_id, occurred_at, event_type, payload_json, modify_quantity_units, modify_limit_price
  ON runtime.runtime_events
  FOR EACH ROW EXECUTE FUNCTION runtime.runtime_events_set_typed_facts();
