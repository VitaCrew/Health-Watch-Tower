-- Seed example domains once per disposable fixture database.
DO $fixture$
BEGIN
    INSERT INTO watch_tower.subject (id, timezone, lifecycle_state) VALUES
	('synthetic-mvp', 'Asia/Seoul', 'active') ON CONFLICT DO NOTHING;
    IF NOT FOUND THEN RETURN; END IF;

INSERT INTO watch_tower.timetable_record_type (id, quantity_field, unit, completion_filter, requires_plan, allowed_responses, domain_id, record_schema, retention, write_adapter, deduplicate_interval, plan_schema, plan_change_policy, disposal_policy, confirm_once_per_plan, plan_item_policy, record_change_policy, record_write_policy, item_schema) VALUES
	('study.focus_session', 'seconds', 's', '{}', false, NULL, 'study', '{"type": "object", "required": ["seconds"], "properties": {"seconds": {"type": "integer", "maximum": 86400, "minimum": 1}}, "additionalProperties": false}', '10 years', NULL, false, NULL, 'require_unlinked', 'local', false, NULL, '{}', '{}', NULL),
	('water', 'ml', 'mL', '{}', false, NULL, 'health', '{"type": "object"}', '10 years', NULL, false, NULL, 'preserve_linked_window', 'local', false, NULL, '{}', '{"allow_multiple_plan_records": true}', NULL),
	('medication', NULL, NULL, '{"response": "taken"}', true, '{taken,skipped}', 'health', '{"type": "object"}', '10 years', NULL, false, NULL, 'preserve_linked_window', 'local', true, NULL, '{}', '{}', NULL),
	('strength', NULL, NULL, '{}', false, NULL, 'health', '{"type": "object"}', '10 years', NULL, false, NULL, 'preserve_linked_window', 'local', false, NULL, '{}', '{"allow_multiple_plan_records": true}', NULL),
	('sleep', NULL, NULL, '{}', false, NULL, 'health', '{"type": "object"}', '10 years', NULL, true, NULL, 'preserve_linked_window', 'local', false, NULL, '{}', '{"allow_multiple_plan_records": true}', NULL),
	('meal', NULL, NULL, '{}', false, NULL, 'health', '{"type": "object"}', '10 years', NULL, false, NULL, 'preserve_linked_window', 'local', false, NULL, '{}', '{"allow_multiple_plan_records": true}', NULL),
	('exercise', NULL, NULL, '{}', false, NULL, 'health', '{"type": "object"}', '10 years', NULL, true, NULL, 'preserve_linked_window', 'local', false, '{"item_type": "exercise_set", "match_fields": ["exercise_id", "variant_id"], "optional_targets": true, "positive_quantity_field": "reps"}', '{"item_type": "exercise_set", "owner_field": "owner_id", "owner_binding_type": "health.fitness.owner", "align_interval": true, "preserve_payload": true}', '{"allow_multiple_plan_records": true}', '{"if": {"properties": {"variant_id": {"const": "barbell"}}}, "else": {"properties": {"load_kg": {"type": "null"}, "load_mode": {"type": "null"}, "exercise_id": {"enum": ["squat", "push_up"]}}}, "then": {"required": ["load_kg"], "properties": {"load_kg": {"type": "number"}, "exercise_id": {"enum": ["squat", "bench_press", "deadlift"]}}}, "type": "object", "required": ["exercise_id", "variant_id", "reps", "set_type"], "properties": {"rpe": {"type": ["number", "null"], "maximum": 10, "minimum": 1}, "reps": {"type": "integer", "maximum": 1000, "minimum": 0}, "load_kg": {"type": ["number", "null"], "maximum": 2000, "exclusiveMinimum": 0}, "set_type": {"enum": ["work", "warmup", "drop", "failure"]}, "load_mode": {"enum": [null, "barbell_total"]}, "variant_id": {"enum": ["barbell", "bodyweight"]}, "exercise_id": {"enum": ["squat", "bench_press", "deadlift", "push_up"]}}, "additionalProperties": false}');

INSERT INTO watch_tower.followup_role (domain_id, role, recipient_binding_types)
SELECT 'health', role, ARRAY['workflow.recipient']
FROM unnest(ARRAY['writer', 'caregiver', 'clinician', 'trainer', 'nutritionist']) AS registered(role);

INSERT INTO watch_tower.ingest_type (domain_id, kind, schema_version, schema, unit, retention, enabled, created_at, quantity_field) VALUES
	('study', 'study.focus_session', 1, '{"type": "object", "required": ["seconds"], "properties": {"seconds": {"type": "integer", "maximum": 86400, "minimum": 1}}, "additionalProperties": false}', 's', '10 years', true, now(), 'seconds');

UPDATE watch_tower.timetable_record_type SET record_schema=$schema$
    {"type":"object","required":["name","amount","unit"],"additionalProperties":false,
     "properties":{"kind":{"const":"meal"},"name":{"type":"string","maxLength":120,"pattern":"\\S"},
       "amount":{"type":"number","exclusiveMinimum":0,"maximum":100000},
       "unit":{"type":"string","maxLength":24,"pattern":"\\S"},
       "nutrients_per_basis":{"type":"object","additionalProperties":false,
         "properties":{"kcal":{"type":"number","minimum":0},"protein_g":{"type":"number","minimum":0},
           "carbs_g":{"type":"number","minimum":0},"fat_g":{"type":"number","minimum":0}}},
       "nutrients":{"type":"object","additionalProperties":{"type":"number","minimum":0}},
       "meal_count":{"const":1},"unresolved_meal":{"type":"boolean"},
       "nutrient_basis_amount":{"type":"number","exclusiveMinimum":0,"maximum":100000},
       "nutrient_basis_unit":{"type":"string","maxLength":24,"pattern":"\\S"},
       "source":{"type":"string"},"source_id":{"type":"string"},
       "catalog":{"type":"object","required":["source","source_id"],"additionalProperties":false,
         "properties":{"source":{"enum":["open_food_facts","usda","mfds"]},
                       "source_id":{"type":"string","pattern":"^[A-Za-z0-9_-]{1,20}$"}}}},
     "dependentRequired":{"source":["source_id"],"source_id":["source"],
       "nutrients_per_basis":["nutrient_basis_amount","nutrient_basis_unit"]}}
$schema$::jsonb, plan_schema='{"type":"object"}'
WHERE (domain_id,id)=('health','meal');

UPDATE watch_tower.timetable_record_type
SET record_schema='{"type":"object","required":["ml"],"properties":{"ml":{"type":"integer","minimum":1,"maximum":20000},"kind":{"const":"water"}}}',
    plan_schema='{"type":"object"}'
WHERE (domain_id,id)=('health','water');

UPDATE watch_tower.timetable_record_type SET record_schema=$schema$
    {"type":"object","required":["exercise","sets","reps","kg"],
     "properties":{"kind":{"const":"strength"},"exercise":{"type":"string","maxLength":120,"pattern":"\\S"},
       "sets":{"type":"integer","minimum":1,"maximum":100},"target_sets":{"type":"integer","minimum":1,"maximum":100},
       "reps":{"type":"integer","minimum":1,"maximum":1000},"kg":{"type":"number","minimum":0,"maximum":2000}}}
$schema$::jsonb, plan_schema='{"type":"object"}',
    payload_normalizer='watch_tower_connectors.validate_strength_targets(jsonb)'::regprocedure
WHERE (domain_id,id)=('health','strength');

INSERT INTO watch_tower.record_source_access_policy (domain_filter, record_id_prefix, read_check, lock_check, lock_group_field, disposal_lock, erasure_identity, dispose_source, connector_owned) VALUES
	('', 'wearable:', 'watch_tower_connectors.wearable_record_access(text,text,text,jsonb)', 'watch_tower_connectors.lock_wearable_record_access(text,text,text,jsonb)', 'provider', 'watch_tower_connectors.lock_wearable_record_disposal(text,text,text,jsonb)', 'watch_tower_connectors.wearable_record_erasure_identity(watch_tower.record)', 'watch_tower_connectors.dispose_wearable_record_source(watch_tower.record)', true);

INSERT INTO watch_tower.timetable_record_type(
    domain_id,id,record_schema,write_adapter,disposal_policy,source_equivalence_field,source_quality_field
) VALUES ('health','nutrition.observation',
    '{"type":"object","required":["nutrients","meal_count","provider","source","source_id","metric"]}',
    'external','local','source_group','source_quality');

INSERT INTO watch_tower.record_source_priority (source_prefix, priority, updated_at) VALUES
	('hevy', 10, now()),
	('strong', 10, now()),
	('strava', 20, now()),
	('garmin', 30, now()),
	('oura', 30, now()),
	('healthkit', 80, now()),
	('apple_health_export', 80, now()),
	('health_connect', 80, now()),
	('samsung_health', 80, now()),
	('manual', 50, now());

UPDATE watch_tower.timetable_record_type
SET record_write_policy=record_write_policy || '{"require_interval":true}'
WHERE (domain_id,id)=('health','sleep');

INSERT INTO watch_tower.state_machine_definition(
    domain_id,machine_id,version,entity_key_field,initial_state,transitions,registered_by,visibility_handler
) VALUES ('health','connector-observations',11,'','{"streams":{},"sequence":0,"reducer_version":11}','[]',
    'service:watch-tower','watch_tower_connectors.visible_connector_state(jsonb)');

INSERT INTO watch_tower.series_profile (domain_id, kind, unit, retention, sample_schema, write_adapter) VALUES
	('study', 'study.focus_activity', 'active_flag', '30 days', '{"enum": [0, 1], "type": "integer"}', NULL),
	('health', 'wearable.heart_rate', 'bpm', '90 days', '{"type": "integer", "maximum": 350, "minimum": 1}', 'external'),
	('health', 'wearable.hrv', 'ms', '365 days', '{"type": "object", "required": ["value_ms", "metric"], "properties": {"metric": {"type": "string"}, "value_ms": {"type": "number"}}}', 'external'),
	('health', 'wearable.gps', 'degrees', '30 days', '{"type": "object", "required": ["latitude", "longitude"], "properties": {"latitude": {"type": "number"}, "longitude": {"type": "number"}, "accuracy_m": {"type": ["number", "null"]}, "altitude_m": {"type": ["number", "null"]}}}', 'external');

INSERT INTO watch_tower.series_source_connection_policy (domain_id, kind, connection_type, provenance_key) VALUES
	('health', 'wearable.heart_rate', 'wearable-device', 'provider'),
	('health', 'wearable.hrv', 'wearable-device', 'provider'),
	('health', 'wearable.gps', 'wearable-device', 'provider');

INSERT INTO watch_tower.series_source_policy (domain_id, kind, read_check, change_handler, write_check) VALUES
	('health', 'wearable.heart_rate', 'watch_tower_connectors.wearable_series_source_access(text,text,text,jsonb)', 'watch_tower_connectors.mark_wearable_series_dirty(text,text,text,timestamp with time zone,jsonb)', NULL),
	('health', 'wearable.hrv', 'watch_tower_connectors.wearable_series_source_access(text,text,text,jsonb)', 'watch_tower_connectors.mark_wearable_series_dirty(text,text,text,timestamp with time zone,jsonb)', NULL),
	('health', 'wearable.gps', 'watch_tower_connectors.wearable_series_source_access(text,text,text,jsonb)', 'watch_tower_connectors.mark_wearable_series_dirty(text,text,text,timestamp with time zone,jsonb)', 'watch_tower_connectors.wearable_gps_write_allowed(text,text,text,jsonb)');
END
$fixture$;
