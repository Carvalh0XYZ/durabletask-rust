use super::*;

#[test]
fn retries_stop_at_the_recorded_failure_or_attempt_limit() -> Result<()> {
    let recovered = retries::run(2, false)?;
    assert_eq!(recovered["attempts"], 3);
    assert_eq!(recovered["retryTimers"], 2);
    assert_eq!(recovered["result"], "recovered");
    let refused = retries::run(0, true)?;
    assert_eq!(refused["attempts"], 1);
    assert_eq!(refused["retryTimers"], 0);
    assert_eq!(refused["result"], "rejected");
    let exhausted = retries::run(9, false)?;
    assert_eq!(exhausted["attempts"], 5);
    assert_eq!(exhausted["retryTimers"], 4);
    assert_eq!(exhausted["result"], "exhausted");
    Ok(())
}

#[test]
fn event_delivery_observes_checkpoint_boundaries_and_logical_timeout() -> Result<()> {
    let output = events::run("Morgan")?;
    assert_eq!(output["greeting"], "Hello, Morgan!");
    assert_eq!(
        output["checkpoints"],
        json!(["01:received", "02:validated", "03:approved"])
    );
    assert_eq!(output["stopped"], json!(["01:received"]));
    assert_eq!(
        output["forwarded"],
        json!({"from":"sender","message":"approved"})
    );
    assert_eq!(output["timeout"], "timeout-observed");
    let error = events::checkpoints(&[(2, "premature")], false).unwrap_err();
    assert!(format!("{error:#}").contains("checkpoint out of order"));
    Ok(())
}

#[test]
fn reverse_activity_settlement_preserves_order_and_business_failures() -> Result<()> {
    let output = parallel::run(
        &[
            ("sensor", false),
            ("lock", true),
            ("switch", false),
            ("light", false),
        ],
        9,
    )?;
    assert_eq!(output["raceWinner"], "fast-timer");
    assert_eq!(output["inFlight"], 4);
    assert_eq!(output["updated"], json!(["sensor", "switch", "light"]));
    assert_eq!(output["failed"], json!(["lock"]));
    assert_eq!(output["results"][0]["appliedVersion"], 9);
    assert_eq!(
        output["results"][1],
        json!({"deviceId":"lock","appliedVersion":0,"status":"blocked-by-policy"})
    );
    let error = parallel::run(&[("sensor", false), ("sensor", true)], 9).unwrap_err();
    assert!(format!("{error:#}").contains("duplicate device"));
    Ok(())
}
