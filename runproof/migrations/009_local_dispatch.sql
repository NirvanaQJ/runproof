ALTER TABLE runproof.experiment
    ADD COLUMN dispatch text NOT NULL DEFAULT 'manual'
        CHECK (dispatch IN ('manual', 'draft', 'started'));

CREATE INDEX experiment_local_dispatch ON runproof.experiment (created_at, id)
    WHERE dispatch = 'started';
