// Microsoft durabletask-python tests/durabletask/{test_purge,test_purge_timeout}.py.
// Both Python entry points have the same request/response contract.
use durabletask::{
    Purge, PurgeResult,
    wire::{PurgeInstancesResponse, purge_instances_request::Request},
};
use prost::Message;

#[tokio::test(flavor = "current_thread")]
async fn single_instance_preserves_recursion_and_completion() {
    for complete in [None, Some(true), Some(false)] {
        for recursive in [None, Some(true), Some(false)] {
            let result = Purge::instance("instance", recursive)
                .execute(async |request| {
                    assert_eq!(
                        request.request,
                        Some(Request::InstanceId("instance".into()))
                    );
                    assert!(request.is_orchestration);
                    assert_eq!(request.recursive, recursive.unwrap_or(true));
                    let bytes = PurgeInstancesResponse {
                        deleted_instance_count: 3,
                        is_complete: complete,
                    }
                    .encode_to_vec();
                    Ok(PurgeInstancesResponse::decode(bytes.as_slice())?)
                })
                .await
                .unwrap();
            assert_eq!(
                result,
                PurgeResult {
                    deleted_instance_count: 3,
                    is_complete: complete
                }
            );
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn filter_preserves_optional_fractional_timeout() {
    for (micros, expected) in [
        (Some(1_500_000), Some((1, 500_000_000))),
        (Some(250_000), Some((0, 250_000_000))),
        (None, None),
    ] {
        let completed = Purge::filtered(Default::default(), false, micros)
            .execute(async |request| {
                let Some(Request::PurgeInstanceFilter(filter)) = request.request else {
                    panic!("missing purge filter")
                };
                assert_eq!(filter.timeout.map(|v| (v.seconds, v.nanos)), expected);
                assert!(!request.recursive);
                assert!(!request.is_orchestration);
                Ok(PurgeInstancesResponse {
                    deleted_instance_count: 1,
                    is_complete: Some(false),
                })
            })
            .await
            .unwrap();
        assert_eq!(completed.is_complete, Some(false));
        assert_eq!(
            PurgeResult::from(PurgeInstancesResponse::default()).is_complete,
            None
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn nonpositive_timeout_prevents_dispatch() {
    for micros in [0, -1_000_000] {
        let error = Purge::filtered(Default::default(), false, Some(micros))
            .execute(async |_| panic!("dispatched invalid timeout"))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("timeout must be greater than zero")
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn rpc_failure_propagates_without_retry() {
    let mut calls = 0;
    let failure = tonic::Status::unavailable("purge failed");
    let result = Purge::instance("instance", None)
        .execute(async |req| {
            calls += 1;
            assert_eq!(req.request, Some(Request::InstanceId("instance".into())));
            Err(failure.clone().into())
        })
        .await;
    let status = result.unwrap_err().downcast::<tonic::Status>().unwrap();
    assert_eq!(status.code(), failure.code());
    assert_eq!(status.message(), failure.message());
    assert_eq!(calls, 1);
}
