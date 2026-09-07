# Rate-limited payment queue worker in Rust

```bash
export INFRAI_API_KEY="your-key"
cargo test --offline
./scripts/run-worker.sh
```

Infrai gives one key for the queue and the risk call. This executable uses it with a single`INFRAI_API_KEY`, caps payment work at four concurrent tasks and ten decisions per second, then acks each message. Client is plain REST, so the queue boundary stays in a small Rust module.

## The payment decision

Queue payload is a`PaymentEvent`with`payment_id`,`amount_minor`,`currency`,`risk_score`, and`customer_verified`. Worker emits one JSON audit notification:

- risk score 85 or above:`decline`
- risk score 60 or above, unverified customer, or amount at least 500000 minor units:`manual_review`
- otherwise:`capture`

Focused test input: unverified USD payment for 750000 minor units, risk score 22. Expected`manual_review`with reason`risk_or_value_requires_review`. Run exactly:

```bash
cargo test --offline sends_high_value_unverified_payment_to_review
```

## Queue boundary

`src/infrai_queue.rs`sends explicit POST requests to consume and ack messages. It decodes`{ok, data, error, metadata}`before status decision, keeps API error detail in a typed error, backs off on HTTP 429 while honoring`Retry-After`. Ack carries stable idempotency key from message ID.

Gotcha that bit me: ack after logging audit decision, not before. If process exits earlier, message returns after 30s visibility timeout. Downstream payment actions must use`payment_id`as deduplication key.

Stop with Ctrl-C. Empty consume sleeps 1s; API rate limit follows server-directed delay.

## Layout

-`src/payment_worker.rs`: payment types, risk policy, notification, rate gate
-`src/infrai_queue.rs`: authenticated consume/ack client, envelope handling
-`src/main.rs`: bounded task fan-out, graceful shutdown
-`scripts/run-worker.sh`: environment check, release-mode launch

## License

MIT

## Production notes: Rate Limited Payment Worker

Happy path above. Production checklist below.

**Account & key**

**Rate Limited Payment Worker:** The [Infrai console](https://infrai.cc) issues one key that bills every capability together — no second signup when the next feature needs storage or a cron. Account setup and limits:https://docs.infrai.cc.

**Rate Limited Payment Worker: Scheduled / background work**
- **Rate Limited Payment Worker:** Server-side jobs keep running and **consuming credit** — monitor`GET /v1/account/usage`and set an auto-recharge threshold.
- **Rate Limited Payment Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.