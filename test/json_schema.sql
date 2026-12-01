\set ON_ERROR_STOP 1
\pset format unaligned
\pset tuples_only on

CREATE TEMP TABLE results (name TEXT, ok BOOL, got TEXT);

CREATE FUNCTION pg_temp.errs(_schema JSONB, _value JSONB) RETURNS TEXT AS
$$ SELECT array_to_string(flow.json_schema_errors(_schema, _value), ' | ') $$ LANGUAGE SQL;

CREATE FUNCTION pg_temp.check_fails(_schema JSONB) RETURNS TEXT AS
$$
BEGIN
  PERFORM flow.json_schema_check(_schema);
  RETURN NULL;
EXCEPTION WHEN OTHERS THEN
  RETURN SQLERRM;
END;
$$ LANGUAGE PLPGSQL;

WITH s(schema) AS (SELECT '{
  "type": "object",
  "required": ["day", "tables"],
  "properties": {
    "day": {"type": "string", "format": "date"},
    "at": {"type": "string", "format": "date-time"},
    "wait": {"type": "string", "format": "interval"},
    "id": {"type": "string", "format": "uuid"},
    "tables": {"type": "array", "minItems": 1, "maxItems": 3, "uniqueItems": true,
               "items": {"type": "string", "pattern": "^[a-z_]+$"}},
    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
    "ratio": {"type": "number", "exclusiveMinimum": 0, "exclusiveMaximum": 1},
    "mode": {"enum": ["ack", "fetch"]},
    "name": {"type": "string", "minLength": 2, "maxLength": 5},
    "dry": {"type": "boolean"},
    "opt": {"type": ["string", "null"]},
    "nested": {"type": "object", "properties": {"x": {"const": 1}},
               "additionalProperties": {"type": "integer"}}
  },
  "additionalProperties": false
}'::JSONB)
INSERT INTO results
SELECT name, got IS NOT DISTINCT FROM expect, got
FROM s, LATERAL (VALUES
  ('valid',
    pg_temp.errs(schema, '{"day": "2026-12-01", "tables": ["a", "b"], "limit": 5, "ratio": 0.5,
      "mode": "ack", "name": "abc", "dry": true, "opt": null, "at": "2026-12-01T10:00:00Z",
      "wait": "5 minutes", "id": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
      "nested": {"x": 1, "y": 2}}'),
    ''),
  ('missing required',
    pg_temp.errs(schema, '{}'),
    '$: missing required property "day" | $: missing required property "tables"'),
  ('integer given 2.5',
    pg_temp.errs(schema, '{"day": "2026-12-01", "tables": ["a"], "limit": 2.5}'),
    '$.limit: expected integer, got a number with a fraction'),
  ('integer accepts 3.0',
    pg_temp.errs(schema, '{"day": "2026-12-01", "tables": ["a"], "limit": 3.0}'),
    ''),
  ('bounds',
    pg_temp.errs(schema, '{"day": "2026-12-01", "tables": ["a"], "limit": 0, "ratio": 1}'),
    '$.limit: must be at least 1 | $.ratio: must be less than 1'),
  ('bad date and format',
    pg_temp.errs(schema, '{"day": "2026-13-01", "tables": ["a"], "at": "tomorrow", "wait": "soon", "id": "x"}'),
    '$.at: not a valid date-time | $.id: not a valid uuid | $.day: not a valid date | $.wait: not a valid interval'),
  ('array rules',
    pg_temp.errs(schema, '{"day": "2026-12-01", "tables": ["a", "a", "B", "c"]}'),
    '$.tables: must have at most 3 items | $.tables: items must be unique | $.tables[2]: must match "^[a-z_]+$"'),
  ('empty array',
    pg_temp.errs(schema, '{"day": "2026-12-01", "tables": []}'),
    '$.tables: must have at least 1 items'),
  ('enum, length, unknown',
    pg_temp.errs(schema, '{"day": "2026-12-01", "tables": ["a"], "mode": "x", "name": "a", "zzz": 1}'),
    '$: unknown property "zzz" | $.mode: must be one of "ack", "fetch" | $.name: must be at least 2 characters'),
  ('wrong types',
    pg_temp.errs(schema, '{"day": 5, "tables": "a", "dry": "yes", "opt": 1}'),
    '$.day: expected string, got number | $.dry: expected boolean, got string | $.opt: expected string or null, got number | $.tables: expected array, got string'),
  ('nested',
    pg_temp.errs(schema, '{"day": "2026-12-01", "tables": ["a"], "nested": {"x": 2, "y": "s"}}'),
    '$.nested.x: must be 1 | $.nested.y: expected integer, got string'),
  ('top level not object',
    pg_temp.errs(schema, '[1]'),
    '$: expected object, got array'),

  ('check: valid schema', pg_temp.check_fails(schema), NULL),
  ('check: x- and annotations', pg_temp.check_fails(
    '{"title": "t", "description": "d", "default": 1, "examples": [1], "$comment": "c", "x-widget": "slider"}'), NULL),
  ('check: unsupported keyword', pg_temp.check_fails('{"type": "object", "oneOf": []}'),
    'argument schema #: "oneOf" is not supported (see flow.json_schema_check())'),
  ('check: nested unsupported', pg_temp.check_fails('{"properties": {"a": {"$ref": "#/x"}}}'),
    'argument schema #/properties/a: "$ref" is not supported (see flow.json_schema_check())'),
  ('check: bad type', pg_temp.check_fails('{"type": "int"}'),
    'argument schema #/type: expected one of string, number, integer, boolean, object, array, null or a list of them'),
  ('check: bad pattern', pg_temp.check_fails('{"pattern": "("}'), NULL),
  ('check: bad format', pg_temp.check_fails('{"format": "email"}'),
    'argument schema #/format: supported formats are date, date-time, time, uuid, interval'),
  ('check: bad minItems', pg_temp.check_fails('{"minItems": -1}'),
    'argument schema #/minItems: expected a non-negative integer'),
  ('check: not an object', pg_temp.check_fails('[]'),
    'argument schema #: a schema must be an object')
) v(name, got, expect);

/* bad pattern: just make sure it's rejected, the message comes from PostgreSQL */
UPDATE results SET ok = got LIKE 'argument schema #/pattern: invalid regular expression:%'
WHERE name = 'check: bad pattern';

SELECT format('%s %s%s', CASE WHEN ok THEN 'PASS' ELSE 'FAIL' END, name,
  CASE WHEN ok THEN '' ELSE E'\n     got: ' || COALESCE(got, '<null>') END)
FROM results;

SELECT format('%s of %s passed', count(*) FILTER (WHERE ok), count(*)) FROM results;
