# Runbook: federation_deliveries pending pile-up

**SLO**: 95% of outbound deliveries complete in < 30s.

## Symptoms

- Grafana panel "Federation — delivery age p95" rising
- Mastodon admins from peer instances DMing "we're not seeing your posts"

## Quick diagnostics

```bash
# 1. Pending rows by age
kubectl -n plaza-data exec -ti postgres-0 -- psql -U plaza -c \
  "SELECT status, count(*),
          min(created_at) AS oldest,
          max(attempts)   AS worst_attempts
     FROM federation_deliveries
    GROUP BY status;"

# 2. Top failing remotes
kubectl -n plaza-data exec -ti postgres-0 -- psql -U plaza -c \
  "SELECT split_part(target_inbox,'/',3) AS host,
          count(*) FILTER (WHERE status='pending') AS pending,
          count(*) FILTER (WHERE status='failed') AS failed,
          max(http_status) AS last_http
     FROM federation_deliveries
    WHERE created_at > now() - interval '1 hour'
    GROUP BY host
    ORDER BY pending DESC LIMIT 10;"

# 3. Worker actually running?
kubectl -n plaza-app logs -l app.kubernetes.io/name=federation-svc --tail=200 | grep -E "deliver|claim"
```

## How a delivery moves

| `status` | Meaning |
| --- | --- |
| `pending` | Waiting for its next attempt at `next_retry_at`. A row being attempted is still `pending`, with `next_retry_at` pushed ahead by a lease (HTTP timeout + 35s) so no other worker picks it up. |
| `success` | The remote inbox answered 2xx. |
| `dropped` | The remote answered a permanent client error (4xx other than 401, 408 and 429). Given up after one attempt. |
| `failed` | Retries exhausted (`DELIVERY_MAX_ATTEMPT`, default 8). |

Retryable failures (5xx, 401, 408, 429, 3xx, transport errors, a signing key that cannot be loaded) back off 30s, 2m, 8m, 32m, 2h8m, 8h32m, then 12h. One delivery per (activity, target inbox): queueing the same one again is a no-op.

A follower whose inbox URL we refuse to deliver to (not https, a private address, longer than 2048 bytes) is skipped when the post is queued, with the warning `skipping follower with an unusable inbox`; no row is created for it.

`DELIVERY_POLL_EVERY` is only how often an idle queue is checked. A backlog is worked through as fast as `DELIVERY_WORKERS` and the remote servers allow.

## Decision matrix

| Symptom | Likely cause | Action |
| --- | --- | --- |
| All hosts pending | Workers stuck or pod scaled to 0 | Check pod count; check logs for fatal |
| One host pending, others fine | Remote down / blocked us | Let backoff run; rows end as `failed` after max attempts |
| Rows stay `pending` with `http_status` 401 (or go straight to `dropped` with 403) on every host | Our signature broken | Rotate key? Check actor private_key_pem; verify HTTP Signature header on a sample request. 401 is retried with backoff until `failed`; dropped rows are not retried: once fixed, set them back to `pending` (see below) |
| Slow but progressing | Too few workers for the backlog, or slow remotes | Raise `DELIVERY_WORKERS` |
| Every delivery fails with `not a public address` | Peer is on http / a private address (dev) | Dev only: `PLAZA_FED_FETCH_ALLOW_INSECURE=true` |

## Move stuck items out of the queue

```sql
-- Mark old failed-but-marked-pending rows as dropped for manual review.
UPDATE federation_deliveries
   SET status='dropped'
 WHERE status='pending'
   AND attempts >= 8
   AND created_at < now() - interval '24 hours';

-- Retry deliveries that were dropped while our signature was broken.
UPDATE federation_deliveries
   SET status='pending', attempts=0, next_retry_at=now()
 WHERE status='dropped'
   AND created_at > now() - interval '24 hours';
```

## Inbox answers worth knowing

| Answer | Why |
| --- | --- |
| 401 | Signature missing or wrong, `Host` is not ours, the sender's key is not RSA 2048–8192 bit, or its actor document could not be fetched (must be `application/activity+json` or `application/ld+json`, no redirect to another host). Each actor is fetched at most once a minute, so a peer that just rotated its key can see 401 for up to a minute; its retry succeeds. |
| 403 | The signer is not the activity's actor, or a known `username@domain` came back under a new actor URI (logged once at warn; the stored row is kept and needs a manual decision). |
| 413 | Body over 512 KiB. |

## Deploying migration 00005

`00005_federation_delivery_idempotency.sql` must be applied before the federation-svc binary that needs it, ideally with federation-svc stopped: queueing a delivery fails until its unique index exists, and building the index blocks writes to `federation_deliveries`. It deletes duplicate rows of the same (activity, target inbox), keeping a delivered one, else a pending one.

## Validate

After the fix, the pending count should fall back to single digits within 5 minutes.
