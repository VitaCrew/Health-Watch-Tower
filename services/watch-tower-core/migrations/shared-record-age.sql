CREATE FUNCTION watch_tower.shared_record_age_allows(p_occurred timestamptz, p_max_age_days integer)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT p_occurred < statement_timestamp()
       AND watch_tower.retention_allows(p_occurred, make_interval(days => p_max_age_days), statement_timestamp());
$$;
