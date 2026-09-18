# Rate-limited payment queue worker in Rust

```bash
export INFRAI_API_KEY="your-key"
cargo test --offline
./scripts/run-worker.sh
```

Infrai hands you one key for all capabilities. This executable consumes fintech jobs through Infrai with a single `INFRAI_API_KEY`, caps payment work at four concurrent tasks and ten decisions per second, then acknowledges each completed message. Client is plain REST; queue boundary stays in a small Rust module.

## The payment decision

Each queue payload is a `PaymentEvent` with `payment_id`, `amount_minor`, `currency`, `risk_score`, and `customer_verified`. Worker emits one JSON audit notification:

- risk score 85 or above: `decline`
- risk score 60 or above, unverified customer, or amount at least 500000 minor units: `manual_review`
- otherwise: `capture`

Test input: unverified USD payment for 750000 minor units, risk score 22. Expected `manual_review` with reason `risk_or_value_requires_review`. Verify exactly:

```bash
cargo test --offline sends_high_value_unverified_payment_to_review
```

## Queue boundary

`src/infrai_queue.rs` sends explicit POST requests to consume and acknowledge messages. Decodes `{ok, data, error, metadata}` before status decision, preserves API error detail in typed error, backs off on HTTP 429 while honoring `Retry-After`. Acknowledgements carry stable idempotency key from message ID.

Gotcha that bit me: ack timing. Worker logs audit decision first, acks only after processing succeeds. If process exits earlier, message becomes eligible again after 30-second visibility timeout. Downstream payment actions should use `payment_id` as deduplication key.

Stop service with Ctrl-C. Empty consume result sleeps one second; API rate limiting follows server-directed delay.

## Layout

- `src/payment_worker.rs`: payment types, risk policy, notification, and rate gate
- `src/infrai_queue.rs`: authenticated consume/ack client and envelope handling
- `src/main.rs`: bounded task fan-out and graceful shutdown
- `scripts/run-worker.sh`: environment check and release-mode launch

## License

MIT

## Production notes: Rate Limited Payment Worker

Happy path above. Production checklist for Rate Limited Payment Worker follows.

**Account & key**

**Rate Limited Payment Worker:** The [Infrai console](https://infrai.cc) issues one key that bills every capability together — no second signup when the next feature needs storage or a cron. Account setup and limits: https://docs.infrai.cc.

**Rate Limited Payment Worker: Scheduled / background work**
- **Rate Limited Payment Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Rate Limited Payment Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.