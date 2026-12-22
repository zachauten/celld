// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The numbers of this node in the text format of Prometheus, for `/metrics` on
//! the internal listener.
//!
//! A label value is one of a few words that this code chooses. Nothing that a peer
//! sends may become one: a phone number or a Call-ID would tell who calls whom, and
//! every new value costs memory in the monitoring system for good.

use std::fmt::{Display, Write};

/// All metrics of this node.
pub fn render() -> String {
    let mut text = Text::default();
    if let Some(sip) = crate::sip::stats() {
        sip.write_metrics(&mut text);
    }
    crate::media::write_metrics(&mut text);
    text.0
}

/// Metrics in the order they were written, each with its help and type.
#[derive(Debug, Default)]
pub(crate) struct Text(String);

pub(crate) type Labels<'a> = &'a [(&'a str, &'a str)];

impl Text {
    pub(crate) fn counter<'a, V: Display>(
        &mut self,
        name: &str,
        help: &str,
        samples: impl IntoIterator<Item = (Labels<'a>, V)>,
    ) {
        self.family(name, help, "counter");
        for (labels, value) in samples {
            self.sample(name, labels, None, value);
        }
    }

    pub(crate) fn gauge(&mut self, name: &str, help: &str, value: impl Display) {
        self.family(name, help, "gauge");
        self.sample(name, &[], None, value);
    }

    pub(crate) fn histogram<'a>(
        &mut self,
        name: &str,
        help: &str,
        samples: impl IntoIterator<Item = (Labels<'a>, &'a Histogram)>,
    ) {
        self.family(name, help, "histogram");
        for (labels, histogram) in samples {
            let bucket = format!("{name}_bucket");
            let mut count = 0;
            for (limit, in_bucket) in histogram.limits.iter().zip(&histogram.counts) {
                count += in_bucket;
                self.sample(&bucket, labels, Some(&limit.to_string()), count);
            }
            count += histogram.above;
            self.sample(&bucket, labels, Some("+Inf"), count);
            self.sample(&format!("{name}_sum"), labels, None, histogram.sum);
            self.sample(&format!("{name}_count"), labels, None, count);
        }
    }

    fn family(&mut self, name: &str, help: &str, kind: &str) {
        let _ = writeln!(self.0, "# HELP {name} {help}\n# TYPE {name} {kind}");
    }

    fn sample(&mut self, name: &str, labels: Labels, limit: Option<&str>, value: impl Display) {
        self.0.push_str(name);
        let labels = labels.iter().copied().chain(limit.map(|limit| ("le", limit)));
        let labels: Vec<_> = labels.map(|(name, value)| format!("{name}=\"{value}\"")).collect();
        if !labels.is_empty() {
            let _ = write!(self.0, "{{{}}}", labels.join(","));
        }
        let _ = writeln!(self.0, " {value}");
    }
}

/// How often a value was at most each of some limits.
#[derive(Clone, Debug)]
pub(crate) struct Histogram {
    limits: &'static [f64],
    /// Values up to each limit and above the one before.
    counts: Vec<u64>,
    above: u64,
    sum: f64,
}

impl Histogram {
    /// `limits` go up.
    pub(crate) fn new(limits: &'static [f64]) -> Self {
        Self {
            limits,
            counts: vec![0; limits.len()],
            above: 0,
            sum: 0.0,
        }
    }

    pub(crate) fn observe(&mut self, value: f64) {
        let bucket = self.limits.iter().position(|limit| value <= *limit);
        *bucket.map_or(&mut self.above, |bucket| &mut self.counts[bucket]) += 1;
        self.sum += value;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_are_in_the_text_format_of_prometheus() {
        let mut setup = Histogram::new(&[0.5, 1.0]);
        for seconds in [0.25, 0.5, 0.75, 4.0] {
            setup.observe(seconds);
        }
        let mut text = Text::default();
        text.gauge("open", "Open now.", 3);
        text.counter("calls_total", "Calls.", [(&[("result", "busy")][..], 2), (&[], 1)]);
        text.histogram("setup_seconds", "Setup.", [(&[("way", "in")][..], &setup)]);
        assert_eq!(
            text.0,
            "# HELP open Open now.\n# TYPE open gauge\nopen 3\n\
             # HELP calls_total Calls.\n# TYPE calls_total counter\n\
             calls_total{result=\"busy\"} 2\ncalls_total 1\n\
             # HELP setup_seconds Setup.\n# TYPE setup_seconds histogram\n\
             setup_seconds_bucket{way=\"in\",le=\"0.5\"} 2\n\
             setup_seconds_bucket{way=\"in\",le=\"1\"} 3\n\
             setup_seconds_bucket{way=\"in\",le=\"+Inf\"} 4\n\
             setup_seconds_sum{way=\"in\"} 5.5\nsetup_seconds_count{way=\"in\"} 4\n"
        );
    }
}
