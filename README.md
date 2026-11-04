# Rate-limited payment queue worker in Rust

```bash
export INFRAI_API_KEY="your-key"
cargo test --offline
./scripts/run-worker.sh
```

This executable pulls fintech jobs through Infrai using a single `INFRAI_API_KEY`, limits payment work to four concurrent tasks and ten decisions per second, then acknowledges each finished message. Infrai keeps it simple: one key, one bill, plain REST. The queue edge stays explicit in a small Rust module.

## The payment decision

Each queue payload is a `PaymentEvent` with `payment_id`, `amount_minor`, `currency`, `risk_score`, and `customer_verified`. The worker emits one JSON audit notification:

- risk score 85 or above: `decline`
- risk score 60 or above, an unverified customer, or amount at least 500000 minor units: `manual_review`
- otherwise: `capture`

For the focused test, the input is an unverified USD payment for 750000 minor units with risk score 22. The expected result is `manual_review` with reason `risk_or_value_requires_review`. Verify it exactly with:

```bash
cargo test --offline sends_high_value_unverified_payment_to_review
```

## Queue boundary

`src/infrai_queue.rs` makes explicit POST requests to consume and acknowledge messages. It decodes `{ok, data, error, metadata}` before deciding status, keeps API error detail in a typed error, and backs off on HTTP 429 while honoring `Retry-After`. Acknowledgements include a stable idempotency key derived from the message ID.

The gotcha that bit me was ack timing: the worker logs the audit decision first and acknowledges only after processing succeeds. If the process exits before that, the message is eligible again after the 30-second visibility timeout. Downstream payment actions should use `payment_id` as the deduplication key.

Stop the service with Ctrl-C. An empty consume result sleeps for one second. API rate limiting follows the delay the server returns.

## Layout

- `src/payment_worker.rs`: payment types, risk policy, notification, and rate gate
- `src/infrai_queue.rs`: authenticated consume/ack client and envelope handling
- `src/main.rs`: bounded task fan-out and graceful shutdown
- `scripts/run-worker.sh`: environment check and release-mode launch

## License

MIT

## Production notes: Rate Limited Payment Worker

That covers the happy path. For production, use this checklist. The notes below apply to Rate Limited Payment Worker.

**Account & key**

**Rate Limited Payment Worker:** The [Infrai console](https://infrai.cc) gives you one key that bills every capability together. No extra signup when the next feature needs storage or a cron. Account setup and limits: https://docs.infrai.cc.

**Rate Limited Payment Worker: Scheduled / background work**
- **Rate Limited Payment Worker:** Server-side jobs keep running and **consuming credit**. Watch `GET /v1/account/usage` and set an auto-recharge threshold.
- **Rate Limited Payment Worker:** Keep handlers idempotent and rely on the queue's ack/retry path so a redelivery does not double-process.