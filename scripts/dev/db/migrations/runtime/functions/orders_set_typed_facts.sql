-- Fills the columns that hold a time, id or number as its own type. They are for sorting, sums and indexes; the text
-- columns are what was received and what the API answers with.
CREATE OR REPLACE FUNCTION runtime.orders_set_typed_facts()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
  NEW.quantity_units_num := CASE
    WHEN NEW.quantity_units ~ '^[0-9]+(\.[0-9]+)?$' THEN NEW.quantity_units::NUMERIC
    ELSE NULL
  END;

  NEW.limit_price_num := CASE
    WHEN NEW.limit_price ~ '^-?[0-9]+(\.[0-9]+)?$' THEN NEW.limit_price::NUMERIC
    ELSE NULL
  END;

  NEW.accepted_at_ts := CASE
    WHEN NEW.accepted_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$' THEN NEW.accepted_at::TIMESTAMPTZ
    ELSE NULL
  END;

  RETURN NEW;
END;
$function$;

CREATE OR REPLACE TRIGGER orders_set_typed_facts BEFORE INSERT OR UPDATE OF quantity_units, limit_price, accepted_at
  ON runtime.orders
  FOR EACH ROW EXECUTE FUNCTION runtime.orders_set_typed_facts();
