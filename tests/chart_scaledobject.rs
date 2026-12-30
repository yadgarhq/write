//! The ScaledObject carries no `cooldownPeriod` (yaadgaar 1261).
//!
//! KEDA applies `cooldownPeriod` only when it scales a workload to zero. The
//! render check holds `autoscaling.minReplicas` at 2 or more while KEDA is on,
//! so the field never acts, and a comment that called it "slow scale-down" was
//! false. Scale-down between 1 and N replicas belongs to the HPA that KEDA
//! creates. Whether to tune it is a provisional autoscaling choice (plan QO5,
//! P5 #854), not this template's.
//!
//! This test reads the template source, because no helm render runs under
//! `cargo test`. It strips Go-template comments and YAML comment lines first, so
//! prose that names the field does not count, and it checks that the
//! ScaledObject is still there, so a moved template cannot make it pass empty.

use std::path::PathBuf;

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("{} must be readable: {why}", path.display()))
}

/// The template with `{{- /* ... */}}` blocks and whole-line `#` comments removed.
fn live_lines(source: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = source;
    let mut stripped = String::new();
    while let Some(start) = rest.find("{{- /*").or_else(|| rest.find("{{/*")) {
        stripped.push_str(&rest[..start]);
        let end = rest[start..]
            .find("*/}}")
            .unwrap_or_else(|| panic!("an unterminated template comment"));
        rest = &rest[start + end + 4..];
    }
    stripped.push_str(rest);
    for line in stripped.lines() {
        if !line.trim_start().starts_with('#') {
            out.push(line.to_string());
        }
    }
    out
}

#[test]
fn the_scaledobject_spec_has_no_cooldown_period() {
    let lines = live_lines(&read("chart/templates/scaledobject.yaml"));
    let text = lines.join("\n");

    assert!(
        text.contains("kind: ScaledObject") && text.contains("minReplicaCount:"),
        "the template no longer renders a ScaledObject spec; this test would pass empty"
    );
    let offenders: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("cooldownPeriod"))
        .collect();
    assert!(
        offenders.is_empty(),
        "KEDA's cooldownPeriod acts only on scale-to-zero and minReplicaCount is >= 2, so it \
         never acts: {offenders:?}"
    );
}

#[test]
fn the_values_expose_no_cooldown_knob() {
    let values = read("chart/values.yaml");
    let live: Vec<&str> = values
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .filter(|line| line.to_lowercase().contains("cooldown"))
        .collect();
    assert!(
        live.is_empty(),
        "a cooldown knob is back in values: {live:?}"
    );
    assert!(
        !read("chart/values.schema.json")
            .to_lowercase()
            .contains("cooldown"),
        "a cooldown knob is back in the values schema"
    );
}
