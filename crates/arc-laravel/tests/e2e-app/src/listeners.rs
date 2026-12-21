use std::sync::Mutex;

use arc_laravel::ArcEventDispatched;
use laravel::container::Inject;
use laravel::event::{Event, listener};

/// In-memory record of committed Arc events seen by the Laravel listener.
#[derive(Default)]
pub struct ArcDeliveries {
    seen: Mutex<Vec<String>>,
}

impl ArcDeliveries {
    pub fn len(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    /// Every delivery seen so far, one `type id#sequence` per line, redeliveries included.
    pub fn lines(&self) -> String {
        let seen = self.seen.lock().unwrap();
        let mut out = String::with_capacity(seen.len() * 24);
        for line in seen.iter() {
            out.push_str(line);
            out.push('\n');
        }
        out
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[listener]
pub async fn on_arc_event(
    event: Event<ArcEventDispatched>,
    deliveries: Inject<ArcDeliveries>,
) -> laravel::Result<()> {
    deliveries.seen.lock().unwrap().push(format!(
        "{} {}#{}",
        event.event.event_type, event.event.aggregate_id, event.event.sequence
    ));
    Ok(())
}
