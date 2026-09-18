use super::*;

#[test]
fn summary_excludes_warmups_and_failed_trials_but_counts_failures() {
    let records = vec![
        json!({"warmup": true, "success": true, "hibernate_seconds": 100.0}),
        json!({"warmup": false, "success": true, "hibernate_seconds": 2.0}),
        json!({"warmup": false, "success": true, "hibernate_seconds": 4.0}),
        json!({"warmup": false, "success": false, "hibernate_seconds": 50.0}),
    ];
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
