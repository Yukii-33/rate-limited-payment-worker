mod infrai_queue;
mod payment_worker;

use infrai_queue::{InfraiError, InfraiQueue, QueueMessage};
use payment_worker::{decide, PaymentError, PaymentEvent, RateGate};
use std::{env, fmt, sync::Arc};
use tokio::sync::Semaphore;

#[derive(Debug)]
enum WorkerError {
    MissingApiKey,
    Queue(InfraiError),
    InvalidPayload(serde_json::Error),
    Payment(PaymentError),
    TaskClosed,
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingApiKey => write!(f, "INFRAI_API_KEY is required"),
            Self::Queue(error) => write!(f, "{error}"),
            Self::InvalidPayload(error) => write!(f, "invalid payment payload: {error}"),
            Self::Payment(error) => write!(f, "payment decision failed: {error}"),
            Self::TaskClosed => write!(f, "worker task closed unexpectedly"),
        }
    }
}

impl std::error::Error for WorkerError {}

impl From<InfraiError> for WorkerError {
    fn from(value: InfraiError) -> Self {
        Self::Queue(value)
    }
}

async fn process_message(
    queue: InfraiQueue,
    gate: RateGate,
    message: QueueMessage,
) -> Result<(), WorkerError> {
    gate.acquire().await;
    let event: PaymentEvent =
        serde_json::from_value(message.payload).map_err(WorkerError::InvalidPayload)?;
    let notification = decide(event).map_err(WorkerError::Payment)?;

    println!(
        "{}",
        serde_json::to_string(&notification).map_err(WorkerError::InvalidPayload)?
    );

    let ack_key = format!("payment-ack-{}", message.message_id);
    queue.ack(&message.message_id, &ack_key).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), WorkerError> {
    let api_key = env::var("INFRAI_API_KEY").map_err(|_| WorkerError::MissingApiKey)?;
    let queue = InfraiQueue::new(api_key);
    let gate = RateGate::per_second(10);
    let concurrency = Arc::new(Semaphore::new(4));

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(()),
            batch = queue.consume(8, 30) => {
                let messages = batch?;
                if messages.is_empty() {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    continue;
                }

                let mut tasks = tokio::task::JoinSet::new();
                for message in messages {
                    let permit = concurrency.clone().acquire_owned().await
                        .map_err(|_| WorkerError::TaskClosed)?;
                    let queue = queue.clone();
                    let gate = gate.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        process_message(queue, gate, message).await
                    });
                }
                while let Some(result) = tasks.join_next().await {
                    result.map_err(|_| WorkerError::TaskClosed)??;
                }
            }
        }
    }
}

