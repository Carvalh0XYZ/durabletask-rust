//! Microsoft durabletask-go/tests/durabletaskscheduler/dts_export_history_test.go.
use super::{WAIT, emulator, isolate};
use anyhow::{Result, ensure};
use durabletask::export_client::ExportError;
use tokio::time::timeout;
use uuid::Uuid;

#[tokio::test]
async fn absent_export_job_has_typed_error() -> Result<()> {
    let _exclusive = isolate().await;
    timeout(WAIT, async {
        let mut client=emulator().await?;
        let id=format!("missing-{}",Uuid::new_v4().simple());
        let mut exports=client.export_history();
        let error=exports.job(&id)?.describe().await.unwrap_err();
        ensure!(matches!(error.downcast_ref::<ExportError>(),Some(ExportError::NotFound(key)) if key==&id),"unexpected missing-job error: {error:#}");
        Ok(())
    }).await?
}
