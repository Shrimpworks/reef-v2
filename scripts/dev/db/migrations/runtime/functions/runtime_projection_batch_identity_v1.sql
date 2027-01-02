-- A batch of results is known by this hash of its members, in order, and of how it is shown. Every field has its length
-- before it, so no two batches can give the same bytes.
CREATE OR REPLACE FUNCTION runtime.runtime_projection_batch_identity_v1(
  p_projection_name text,
  p_event_stream text,
  p_projection_stage text,
  p_include_fills boolean,
  p_candidates jsonb
)
 RETURNS text
 LANGUAGE sql
 IMMUTABLE STRICT
AS $function$
  SELECT encode(
    sha256(
      int4send(1)
      || int4send(octet_length(convert_to(p_projection_name, 'UTF8')))
      || convert_to(p_projection_name, 'UTF8')
      || int4send(octet_length(convert_to(p_event_stream, 'UTF8')))
      || convert_to(p_event_stream, 'UTF8')
      || int4send(octet_length(convert_to(p_projection_stage, 'UTF8')))
      || convert_to(p_projection_stage, 'UTF8')
      || CASE WHEN p_include_fills THEN decode('01', 'hex') ELSE decode('00', 'hex') END
      || int4send(jsonb_array_length(p_candidates))
      || COALESCE(
        (
          SELECT string_agg(
            int4send((candidate->>'partitionId')::INTEGER)
            || int8send((candidate->>'streamSequence')::BIGINT)
            || int4send(octet_length(convert_to(candidate->>'commandId', 'UTF8')))
            || convert_to(candidate->>'commandId', 'UTF8')
            || int4send(octet_length(convert_to(candidate->>'canonicalBatchId', 'UTF8')))
            || convert_to(candidate->>'canonicalBatchId', 'UTF8')
            || int4send(octet_length(convert_to(candidate->>'commandType', 'UTF8')))
            || convert_to(candidate->>'commandType', 'UTF8')
            || int4send(octet_length(convert_to(candidate->>'payloadHash', 'UTF8')))
            || convert_to(candidate->>'payloadHash', 'UTF8'),
            ''::BYTEA ORDER BY ordinality
          )
          FROM jsonb_array_elements(p_candidates) WITH ORDINALITY AS members(candidate, ordinality)
        ),
        ''::BYTEA
      )
    ),
    'hex'
  );
$function$;
