//! Dashboard: the CLI scaffold's `admin/dashboard.html` (status, metrics, recent events).

use arc_workbench_rune::components::{
    badge, empty_state, metric_grid, mono_inline, page_head, panel, panel_head,
};
use arc_workbench_rune::data::Metric;
use arc_workbench_rune::{Tone, Ui};
use rune::El;

/// Never fabricated: unconfigured telemetry shows "-" and says so.
pub const METRICS: [Metric<'static>; 4] = [
    Metric {
        label: "Event store",
        value: "Connected",
        note: "Authoritative write log",
    },
    Metric {
        label: "Read models",
        value: "Available",
        note: "Projection store reachable",
    },
    Metric {
        label: "Throughput",
        value: "-",
        note: "Telemetry not configured",
    },
    Metric {
        label: "Dead letters",
        value: "-",
        note: "Distributed lane not configured",
    },
];

pub fn view(ui: &Ui) -> Vec<El> {
    vec![
        page_head(
            ui,
            "page-head",
            "Operations / overview",
            "System workbench",
            Some(badge(ui, "badge-available", "AVAILABLE", Tone::Success)),
        ),
        metric_grid(ui, "metric-grid", &METRICS),
        panel(
            ui,
            "recent-events",
            Some(panel_head(
                ui,
                "Recent events",
                Some(mono_inline(ui, "LIVE DATA UNAVAILABLE")),
            )),
            empty_state(
                ui,
                "empty",
                "00",
                "No telemetry source",
                "Configure an event telemetry adapter to display recent activity. Arc never fabricates operational metrics.",
            ),
        ),
    ]
}
