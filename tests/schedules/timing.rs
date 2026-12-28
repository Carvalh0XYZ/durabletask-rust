// Behavioral ports of Microsoft durabletask-go/durabletaskscheduler/scheduled_tasks*_test.go.
use super::*;
use chrono::{DateTime, TimeDelta as Delta, Utc};
use durabletask::schedules::timing::{GoTimeSpan, RunTiming};

fn at(text: &str) -> DateTime<Utc> {
    text.parse().unwrap()
}

#[test]
fn spans_round_trip_without_losing_a_tick() {
    for (nanos, wire) in [
        (0, "00:00:00"),
        (1_000_000_000, "00:00:01"),
        (1_500_000_000, "00:00:01.5000000"),
        (100, "00:00:00.0000001"),
        (86_400_000_000_000, "1.00:00:00"),
        (93_784_500_000_000, "1.02:03:04.5000000"),
        (9_223_372_036_854_775_800, "106751.23:47:16.8547758"),
    ] {
        let span = GoTimeSpan::try_from(Duration::from_nanos(nanos)).unwrap();
        assert_eq!(serde_json::to_value(span).unwrap(), wire);
        assert_eq!(
            serde_json::from_value::<GoTimeSpan>(json!(wire))
                .unwrap()
                .duration(),
            Duration::from_nanos(nanos)
        );
    }
    assert_eq!(
        "26:03:04.5".parse::<GoTimeSpan>().unwrap().to_string(),
        "1.02:03:04.5000000"
    );
}

#[test]
fn malformed_and_overflowing_spans_are_rejected() {
    for text in [
        "-00:00:01",
        "00:00",
        "00:60:00",
        "00:00:60",
        "00:00:00.00000001",
        "1.24:00:00",
        "abc",
        "1.aa:00:00",
        "106751.23:47:16.8547759",
        "18446744073709551615:00:00",
        "00:00:00.-5",
        "00:00:00.",
    ] {
        assert!(
            serde_json::from_value::<GoTimeSpan>(json!(text)).is_err(),
            "{text}"
        );
    }
    assert!(serde_json::from_value::<GoTimeSpan>(json!(5)).is_err());
    assert!(GoTimeSpan::try_from(Duration::from_nanos(1)).is_err());
    assert!(GoTimeSpan::try_from(Duration::MAX).is_err());
}

#[tokio::test]
async fn too_long_for_go_fails_before_dispatch_without_changing_python() {
    let mut backend = Backend::default();
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    let mut handle = tasks.schedule("daily").unwrap();
    let seconds = 10_000_000_000.0;
    let patch = ScheduleUpdateOptions {
        interval: Some(seconds.try_into().unwrap()),
        ..Default::default()
    };
    for result in [
        handle.create(daily(seconds)).await,
        handle.update(patch).await,
    ] {
        assert!(matches!(
            result.unwrap_err().downcast_ref::<ScheduleError>(),
            Some(ScheduleError::Validation(_))
        ));
    }
    assert!(backend.starts.is_empty() && backend.waits.is_empty());
    ScheduledTaskClient::new(&mut backend)
        .with_worker(ScheduleWorker::Python)
        .create(daily(seconds))
        .await
        .unwrap();
    assert_eq!(backend.starts.len(), 1);
    assert_eq!(
        envelope(&backend.starts[0])["input"]["interval_seconds"],
        seconds
    );
}

#[test]
fn first_run_and_stored_deadlines_choose_the_correct_anchor() {
    let now = at("2026-08-27T12:00:00Z");
    let shifted = |seconds: i64| now + Delta::seconds(seconds);
    for (start, created, last, next, millis, immediate, want) in [
        (Some(300), None, None, None, 300000, false, 300000),
        (Some(300), None, None, None, 300000, true, 300000),
        (Some(90), None, Some(-3600), None, 300000, false, 90000),
        (Some(-300), None, None, None, 300000, true, 0),
        (Some(-300), None, None, None, 180000, false, 60000),
        (Some(-600), None, Some(-60), None, 180000, true, 120000),
        (Some(-540), None, None, None, 180000, false, 180000),
        (Some(0), None, None, None, 300000, false, 300000),
        (Some(-4), None, None, None, 1500, false, 500),
        (None, Some(-600), None, None, 180000, false, 120000),
        (None, None, None, None, 300000, false, 300000),
        (Some(-3600), None, None, Some(-3600), 300000, true, -3600000),
        (Some(-3600), None, None, None, 2700000, false, 1800000),
    ] {
        let timing = RunTiming {
            start_at: start.map(shifted),
            created_at: created.map(shifted),
            last_run_at: last.map(shifted),
            next_run_at: next.map(shifted),
            interval: Duration::from_millis(millis),
            start_immediately_if_late: immediate,
        };
        assert_eq!(
            timing.next_run(now).unwrap(),
            now + Delta::milliseconds(want),
            "{timing:?}"
        );
    }
    let mut timing = RunTiming {
        start_at: Some(at("0001-01-01T00:00:00.0000001Z")),
        interval: Duration::from_secs(1),
        ..Default::default()
    };
    assert_eq!(timing.next_run(now).unwrap(), now + Delta::nanoseconds(100));
    timing.start_at = Some(at("0001-01-01T00:00:00Z"));
    timing.created_at = Some(now - Delta::hours(100000));
    assert_eq!(timing.next_run(now).unwrap(), now + Delta::seconds(1));
    timing.last_run_at = Some(now);
    timing.start_immediately_if_late = true;
    assert_eq!(timing.next_run(now).unwrap(), now + Delta::seconds(1));
    for millis in [0, 500] {
        timing.interval = Duration::from_millis(millis);
        assert!(matches!(
            timing.next_run(now),
            Err(ScheduleError::Validation(_))
        ));
    }
}

#[test]
fn elapsed_time_keeps_its_phase_across_millennia() {
    let now = at("2026-08-27T12:34:56.789012300Z");
    let min = at("0001-01-01T00:00:00.0000001Z");
    for (start, nanos) in [
        (min, 1_000_000_000),
        (min, 1_500_000_000),
        (at("1200-06-01T03:04:05.000000600Z"), 25_200_000_000_000),
        (now - Delta::nanoseconds(987654321), 90_000_000_000),
        (at("1926-08-27T12:34:56.789012300Z"), 787_000_000_000),
        (min, 720_000_000_000_000_000),
    ] {
        let timing = RunTiming {
            start_at: Some(start),
            interval: Duration::from_nanos(nanos),
            ..Default::default()
        };
        let next = timing.next_run(now).unwrap();
        assert!(next > now && next <= now + timing.interval);
        let offset = next - start;
        let total =
            i128::from(offset.num_seconds()) * 1_000_000_000 + i128::from(offset.subsec_nanos());
        assert_eq!(total % i128::from(nanos), 0);
    }
    let now = at("2026-08-27T12:00:00.000000500Z");
    for (start, interval, remaining) in [
        (now, 60_000_000_000, 60_000_000_000),
        (now - Delta::milliseconds(999), 1_000_000_000, 1_000_000),
        (now - Delta::hours(3), 3_600_000_000_000, 3_600_000_000_000),
        (min, 1_000_000_000, 999_999_600),
        (min, 1_234_567_891, 938_967_978),
    ] {
        let timing = RunTiming {
            start_at: Some(start),
            interval: Duration::from_nanos(interval),
            ..Default::default()
        };
        assert_eq!(
            timing.next_run(now).unwrap(),
            now + Delta::nanoseconds(remaining)
        );
    }
}

#[test]
fn last_dotnet_tick_is_inclusive_and_overflow_is_an_error() {
    let max = at("9999-12-31T23:59:59.999999900Z");
    let mut timing = RunTiming {
        interval: Duration::from_secs(3600),
        ..Default::default()
    };
    assert_eq!(timing.next_run(max - Delta::hours(1)).unwrap(), max);
    assert!(matches!(
        timing.next_run(max - Delta::hours(1) + Delta::nanoseconds(100)),
        Err(ScheduleError::Validation(_))
    ));
    timing.interval = Duration::from_secs(86400);
    assert!(matches!(
        timing.next_run(max - Delta::seconds(1)),
        Err(ScheduleError::Validation(_))
    ));
}

#[tokio::test]
async fn go_create_and_update_preserve_ticks_and_explicit_resets() {
    use durabletask::scheduled_models::ScheduleTime;
    let min = "0001-01-01T00:00:00Z";
    let tick = "0001-01-01T00:00:00.0000001Z";
    let max = "9999-12-31T23:59:59.9999999Z";
    let raw = json!({"key":"value with \"quotes\""});
    let mut backend = Backend::default();
    let mut tasks = ScheduledTaskClient::new(&mut backend);
    let exact = |s: &str| ScheduleTime::Aware(s.parse().unwrap());
    for (id, start, end, input) in [
        ("min", Some(min), None, None),
        ("near-min", Some(tick), None, None),
        ("max", None, Some(max), None),
        ("日程-🌟", None, None, Some(raw.clone())),
    ] {
        let mut options = ScheduleCreationOptions::new(id, "Run", 1.0).unwrap();
        options.start_at = start.map(exact);
        options.end_at = end.map(exact);
        options.orchestration_input = input;
        tasks.create(options).await.unwrap();
    }
    let mut handle = tasks.schedule("max").unwrap();
    handle.update(Default::default()).await.unwrap();
    handle
        .update(ScheduleUpdateOptions {
            orchestration_name: Some(String::new()),
            ..Default::default()
        })
        .await
        .unwrap();
    handle
        .update(ScheduleUpdateOptions {
            end_at: Some(exact(min)),
            ..Default::default()
        })
        .await
        .unwrap();
    let inputs: Vec<_> = backend
        .starts
        .iter()
        .map(|request| envelope(request)["Input"].take())
        .collect();
    for (index, id) in ["min", "near-min", "max", "日程-🌟"]
        .into_iter()
        .enumerate()
    {
        let mut expected = json!({"ScheduleId":id,"OrchestrationName":"Run","Interval":"00:00:01","StartImmediatelyIfLate":false});
        match index {
            1 => expected["StartAt"] = tick.into(),
            2 => expected["EndAt"] = max.into(),
            3 => expected["OrchestrationInput"] = raw.to_string().into(),
            _ => (),
        }
        assert_eq!(inputs[index], expected);
        let span: GoTimeSpan = serde_json::from_value(inputs[index]["Interval"].clone()).unwrap();
        assert_eq!(span.duration(), Duration::from_secs(1));
    }
    assert_eq!(
        at(inputs[1]["StartAt"].as_str().unwrap()),
        at(min) + Delta::nanoseconds(100)
    );
    assert_eq!(at(inputs[2]["EndAt"].as_str().unwrap()), at(max));
    assert_eq!(
        serde_json::from_str::<Value>(inputs[3]["OrchestrationInput"].as_str().unwrap()).unwrap(),
        raw
    );
    assert_eq!(inputs[4], json!({}));
    assert_eq!(inputs[5], json!({"OrchestrationName":""}));
    assert_eq!(inputs[6], json!({"EndAt":min}));
}
