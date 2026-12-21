use arc_core::aggregate::{Aggregate, Command};
use arc_core::event::{Event as ArcEvent, NewEvent};
use async_trait::async_trait;

/// Event-sourcing side: commands checked by `handle` before anything is stored.
#[derive(Clone)]
pub enum AccountCommand {
    Open { id: String },
    Deposit { id: String, amount: i64 },
}

impl Command for AccountCommand {
    fn aggregate_id(&self) -> &str {
        match self {
            AccountCommand::Open { id } | AccountCommand::Deposit { id, .. } => id,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct AccountError(pub &'static str);

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub struct Account {
    pub version: i64,
    pub opened: bool,
    pub balance: i64,
}

#[async_trait]
impl Aggregate for Account {
    type Command = AccountCommand;
    type Event = ();
    type Error = AccountError;

    fn aggregate_type() -> &'static str {
        "Account"
    }

    fn version(&self) -> i64 {
        self.version
    }

    async fn handle(&self, command: AccountCommand) -> Result<Vec<ArcEvent>, AccountError> {
        let (id, event_type, payload) = match command {
            AccountCommand::Open { id } => {
                if self.opened {
                    return Err(AccountError("account already open"));
                }
                (id, "AccountOpened", serde_json::json!({}))
            }
            AccountCommand::Deposit { id, amount } => {
                if !self.opened {
                    return Err(AccountError("account not open"));
                }
                if amount <= 0 {
                    return Err(AccountError("deposit must be positive"));
                }
                (id, "Deposited", serde_json::json!({ "amount": amount }))
            }
        };
        Ok(vec![ArcEvent::new(NewEvent {
            aggregate_type: "Account",
            aggregate_id: &id,
            sequence: self.version + 1,
            event_type,
            payload,
        })])
    }

    fn apply(&mut self, event: &ArcEvent) {
        self.version = event.sequence;
        match event.event_type.as_str() {
            "AccountOpened" => self.opened = true,
            "Deposited" => self.balance += event.payload["amount"].as_i64().unwrap_or(0),
            _ => {}
        }
    }
}
