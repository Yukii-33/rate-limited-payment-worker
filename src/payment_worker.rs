use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};

#[derive(Debug, Clone, Deserialize)]
pub struct PaymentEvent {
    pub payment_id: String,
    pub amount_minor: u64,
    pub currency: String,
    pub risk_score: u8,
    pub customer_verified: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskAction {
    Capture,
    ManualReview,
    Decline,
}

#[derive(Debug, Serialize)]
pub struct AuditNotification {
    pub payment_id: String,
    pub action: RiskAction,
    pub reason: &'static str,
    pub amount_minor: u64,
    pub currency: String,
}

#[derive(Debug)]
pub enum PaymentError {
    InvalidRiskScore(u8),
}

impl fmt::Display for PaymentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRiskScore(score) => write!(f, "risk score {score} is outside 0..=100"),
        }
    }
}

impl std::error::Error for PaymentError {}

pub fn decide(event: PaymentEvent) -> Result<AuditNotification, PaymentError> {
    if event.risk_score > 100 {
        return Err(PaymentError::InvalidRiskScore(event.risk_score));
    }

    let (action, reason) = if event.risk_score >= 85 {
        (RiskAction::Decline, "risk_score_at_least_85")
    } else if event.risk_score >= 60 || !event.customer_verified || event.amount_minor >= 500_000 {
        (RiskAction::ManualReview, "risk_or_value_requires_review")
    } else {
        (RiskAction::Capture, "verified_low_risk_payment")
    };

    Ok(AuditNotification {
        payment_id: event.payment_id,
        action,
        reason,
        amount_minor: event.amount_minor,
        currency: event.currency,
    })
}

#[derive(Clone)]
pub struct RateGate {
    spacing: Duration,
    next_slot: Arc<Mutex<Instant>>,
}

impl RateGate {
    pub fn per_second(rate: u32) -> Self {
        Self {
            spacing: Duration::from_secs_f64(1.0 / f64::from(rate.max(1))),
            next_slot: Arc::new(Mutex::new(Instant::now())),
        }
    }

    pub async fn acquire(&self) {
        let mut next = self.next_slot.lock().await;
        let now = Instant::now();
        if *next > now {
            tokio::time::sleep_until(*next).await;
        }
        *next = Instant::now() + self.spacing;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sends_high_value_unverified_payment_to_review() {
        let notification = decide(PaymentEvent {
            payment_id: "pay_42".into(),
            amount_minor: 750_000,
            currency: "USD".into(),
            risk_score: 22,
            customer_verified: false,
        })
        .expect("valid event");

        assert_eq!(notification.action, RiskAction::ManualReview);
        assert_eq!(notification.reason, "risk_or_value_requires_review");
        assert_eq!(notification.payment_id, "pay_42");
    }
}

