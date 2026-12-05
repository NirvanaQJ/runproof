ALTER TABLE runproof.experiment
    ADD COLUMN parent_experiment_id uuid REFERENCES runproof.experiment(id),
    ADD COLUMN rerun_diff jsonb,
    ADD CHECK ((parent_experiment_id IS NULL) = (rerun_diff IS NULL)),
    ADD CHECK (parent_experiment_id IS NULL OR parent_experiment_id <> id);

ALTER TABLE runproof.attempt
    ADD COLUMN result_sha256 text CHECK (result_sha256 ~ '^[0-9a-f]{64}$');

CREATE TABLE runproof.attempt_event (
    attempt_id uuid NOT NULL REFERENCES runproof.attempt(id),
    seq integer NOT NULL CHECK (seq > 0),
    kind text NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    details jsonb NOT NULL,
    PRIMARY KEY (attempt_id, seq)
);

-- Callers holding the attempt row lock serialize appends within that attempt.
CREATE FUNCTION runproof.append_attempt_event(attempt uuid, event_kind text, payload jsonb)
RETURNS void LANGUAGE sql AS $$
    INSERT INTO runproof.attempt_event (attempt_id, seq, kind, details)
    SELECT attempt, coalesce(max(seq), 0) + 1, event_kind, payload
    FROM runproof.attempt_event WHERE attempt_id = attempt;
$$;

CREATE FUNCTION runproof.capture_attempt_events() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM runproof.append_attempt_event(NEW.id, 'CLAIMED',
            jsonb_build_object('fencing_token', NEW.fencing_token, 'lease_until', NEW.lease_until));
        RETURN NEW;
    END IF;
    IF OLD.local_process IS NULL AND NEW.local_process IS NOT NULL THEN
        PERFORM runproof.append_attempt_event(NEW.id, 'PROCESS_REGISTERED',
            jsonb_build_object('kind', NEW.local_process ->> 'kind'));
    END IF;
    IF NEW.last_heartbeat_at IS DISTINCT FROM OLD.last_heartbeat_at THEN
        PERFORM runproof.append_attempt_event(NEW.id, 'HEARTBEAT',
            jsonb_build_object('lease_until', NEW.lease_until));
    END IF;
    IF OLD.expired_at IS NULL AND NEW.expired_at IS NOT NULL THEN
        PERFORM runproof.append_attempt_event(NEW.id, 'LEASE_EXPIRED', '{}'::jsonb);
    END IF;
    IF NEW.local_cleanup_state IS DISTINCT FROM OLD.local_cleanup_state THEN
        PERFORM runproof.append_attempt_event(NEW.id, 'CLEANUP_RECORDED',
            jsonb_build_object('state', NEW.local_cleanup_state));
    END IF;
    IF OLD.cancel_acknowledged_at IS NULL AND NEW.cancel_acknowledged_at IS NOT NULL THEN
        PERFORM runproof.append_attempt_event(NEW.id, 'CANCELLATION_ACKNOWLEDGED', '{}'::jsonb);
    END IF;
    IF OLD.finished_at IS NULL AND NEW.finished_at IS NOT NULL THEN
        PERFORM runproof.append_attempt_event(NEW.id, 'RESULT_ACCEPTED',
            jsonb_build_object('execution', NEW.result ->> 'execution', 'result_sha256', NEW.result_sha256));
    END IF;
    IF OLD.late_result IS NULL AND NEW.late_result IS NOT NULL THEN
        PERFORM runproof.append_attempt_event(NEW.id, 'LATE_RESULT_REJECTED',
            jsonb_build_object('execution', NEW.late_result ->> 'execution'));
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER attempt_execution_history AFTER INSERT OR UPDATE ON runproof.attempt
FOR EACH ROW EXECUTE FUNCTION runproof.capture_attempt_events();

CREATE FUNCTION runproof.capture_attempt_cancellation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.execution IS DISTINCT FROM 'CANCELLED' AND NEW.execution = 'CANCELLED'
        AND NEW.current_attempt_id IS NOT NULL THEN
        PERFORM 1 FROM runproof.attempt WHERE id = NEW.current_attempt_id FOR UPDATE;
        PERFORM runproof.append_attempt_event(NEW.current_attempt_id, 'CANCELLATION_REQUESTED', '{}'::jsonb);
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER attempt_cancellation_history AFTER UPDATE OF execution ON runproof.job
FOR EACH ROW EXECUTE FUNCTION runproof.capture_attempt_cancellation();
