-- Fills the columns that hold a time, id or number as its own type. They are for sorting, sums and indexes; the text
-- columns are what was received and what the API answers with.
CREATE OR REPLACE FUNCTION runtime.executions_set_typed_facts()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
  NEW.event_id_uuid := CASE
    WHEN NEW.event_id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' THEN NEW.event_id::UUID
    ELSE NULL
  END;

  NEW.quantity_units_num := CASE
    WHEN NEW.quantity_units ~ '^[0-9]+(\.[0-9]+)?$' THEN NEW.quantity_units::NUMERIC
    ELSE NULL
  END;

  NEW.execution_price_num := CASE
    WHEN NEW.execution_price ~ '^-?[0-9]+(\.[0-9]+)?$' THEN NEW.execution_price::NUMERIC
    ELSE NULL
  END;

  NEW.occurred_at_ts := CASE
    WHEN NEW.occurred_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$' THEN NEW.occurred_at::TIMESTAMPTZ
    ELSE NULL
  END;

  RETURN NEW;
END;
$function$;

CREATE OR REPLACE TRIGGER executions_set_typed_facts BEFORE INSERT OR UPDATE OF event_id, quantity_units, execution_price, occurred_at
  ON runtime.executions
  FOR EACH ROW EXECUTE FUNCTION runtime.executions_set_typed_facts();
