//! The server's lifecycle as the application sees it.

/// How the end of the server went: what did not finish in the time that Arc gives it.
///
/// Work that timed out can still be running.
#[non_exhaustive]
#[derive(Clone, Debug, Default)]
pub struct ShutdownReport {
    /// The aggregate types whose after-response deliveries were still running after ten seconds.
    pub deliveries_timed_out: Vec<String>,
    /// The publication acknowledgements that could not be stored. Their events are delivered again.
    pub flush_failures: Vec<FlushFailure>,
    /// The publication relay or the projection catch-up did not finish its pass within ten
    /// seconds and was aborted.
    pub background_timed_out: bool,
}

impl ShutdownReport {
    /// A report of a clean end.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether everything ended in time.
    pub fn is_clean(&self) -> bool {
        self.deliveries_timed_out.is_empty()
            && self.flush_failures.is_empty()
            && !self.background_timed_out
    }
}

/// The acknowledgements of one aggregate that [`ShutdownReport`] reports as not stored.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushFailure {
    pub aggregate_type: String,
    pub error: String,
}

impl FlushFailure {
    pub fn new(aggregate_type: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            aggregate_type: aggregate_type.into(),
            error: error.into(),
        }
    }
}
