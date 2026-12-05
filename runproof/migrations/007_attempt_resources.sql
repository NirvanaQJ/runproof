ALTER TABLE runproof.attempt
    ADD COLUMN process_tracking boolean NOT NULL DEFAULT false,
    ADD COLUMN local_process json,
    ADD COLUMN local_cleanup_state text CHECK (local_cleanup_state IN (
        'NOT_DISPATCHED', 'WORKER_CONFIRMED', 'ALREADY_EXITED', 'TERMINATED', 'UNVERIFIED'
    )),
    ADD COLUMN local_cleanup_at timestamptz,
    ADD CHECK (local_process IS NULL OR process_tracking),
    ADD CHECK ((local_cleanup_at IS NOT NULL) =
        (local_cleanup_state IS NOT NULL AND local_cleanup_state <> 'UNVERIFIED'));
