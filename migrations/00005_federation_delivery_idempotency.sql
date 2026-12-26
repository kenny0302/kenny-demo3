-- DEPLOY ORDER: apply this migration BEFORE deploying the federation-svc
-- binary that goes with it. That binary enqueues deliveries with
--   INSERT ... ON CONFLICT (activity_id, target_inbox) DO NOTHING
-- which Postgres rejects until the unique index below exists.
--
-- Apply it with federation-svc stopped if you can: building the index holds
-- a lock that blocks every write to federation_deliveries (enqueue, claim,
-- settle) until it is done, and the DELETE below should not race with a
-- running delivery worker. The older binary keeps working with the index in
-- place, except that an enqueue repeated for the same (activity, inbox)
-- now fails for it instead of adding a duplicate row.

-- +goose Up
-- +goose StatementBegin
-- Enqueueing a delivery must be idempotent per (activity, target inbox): the
-- enqueuer is re-run whenever its event is redelivered.

-- Redelivered events could queue the same delivery twice before this index
-- existed. Keep one row of each (activity_id, target_inbox) so the index can
-- be built: a delivered one if there is one (so it is not sent again), else
-- a pending one (so it is still sent), else whatever is left; the lowest id
-- among equals.
DELETE FROM federation_deliveries
 WHERE id IN (
     SELECT id
       FROM (
           SELECT id,
                  row_number() OVER (
                      PARTITION BY activity_id, target_inbox
                      ORDER BY CASE status
                                   WHEN 'success' THEN 0
                                   WHEN 'pending' THEN 1
                                   ELSE 2
                               END,
                               id
                  ) AS keep_rank
             FROM federation_deliveries
       ) ranked
      WHERE keep_rank > 1
 );

CREATE UNIQUE INDEX fd_activity_target
    ON federation_deliveries (activity_id, target_inbox);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP INDEX IF EXISTS fd_activity_target;
-- +goose StatementEnd
