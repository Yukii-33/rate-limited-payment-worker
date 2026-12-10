# Rate-limited payment queue worker in Rust

```bash
export INFRAI_API_KEY="your-key"
cargo test --offline
./scripts/run-worker.sh
```

This executable consumes fintech jobs through Infrai with a single `INFRAI_API_KEY`, caps payment work at four concurrent tasks and ten decisions per second, then acknowledges each completed message. The client is plain REST, so the queue boundary stays visible in a small Rust module.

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

`src/infrai_queue.rs` sends explicit POST requests to consume and acknowledge messages. It decodes `{ok, data, error, metadata}` before making a status decision, preserves API error detail in a typed error, and backs off on HTTP 429 while honoring `Retry-After`. Acknowledgements carry a stable idempotency key derived from the message ID.

The operational gotcha is ack timing: the worker logs the audit decision first and acknowledges only after processing succeeds. If the process exits earlier, the message becomes eligible again after the 30-second visibility timeout; downstream payment actions should therefore use `payment_id` as their deduplication key.

Stop the service with Ctrl-C. An empty consume result sleeps for one second, while API rate limiting follows the server-directed delay.

## Layout

- `src/payment_worker.rs`: payment types, risk policy, notification, and rate gate
- `src/infrai_queue.rs`: authenticated consume/ack client and envelope handling
- `src/main.rs`: bounded task fan-out and graceful shutdown
- `scripts/run-worker.sh`: environment check and release-mode launch

## License

MIT

## Production notes: Rate Limited Payment Worker

Above is the happy path. The production checklist: The details below apply to Rate Limited Payment Worker.

**Account & key**

**Rate Limited Payment Worker:** The [Infrai console](https://infrai.cc) issues one key that bills every capability together — no second signup when the next feature needs storage or a cron. Account setup and limits: https://docs.infrai.cc.

**Rate Limited Payment Worker: Scheduled / background work**
- **Rate Limited Payment Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Rate Limited Payment Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.

## Common questions

**Why is there no client library in the dependencies?**  
One is not needed: `queue.consume` is a single HTTPS call inside `src/infrai_queue.rs`, and `cargo run` is the only tooling involved. For a payment risk worker example that is the entire dependency story.
