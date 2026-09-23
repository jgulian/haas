use super::*;

#[test]
fn summary_excludes_warmups_and_failed_trials_but_counts_failures() {
    let records = [
        (true, true, 100.0),
        (false, true, 2.0),
        (false, true, 4.0),
        (false, false, 50.0),
    ]
    .map(|(warmup, success, hibernate)| TrialRecord {
        warmup,
        success,
        hibernate_seconds: Some(hibernate),
        ..Default::default()
    });
    let result = summary(&records);
    assert_eq!(result["measured_trials"], 3);
    assert_eq!(result["failures"], 1);
    assert_eq!(result["metrics_seconds"]["hibernate_seconds"]["mean"], 3.0);
    assert_eq!(
        result["metrics_seconds"]["hibernate_seconds"]["median"],
        3.0
    );
    assert_eq!(summary(&[])["metrics_seconds"], json!({}));
}
