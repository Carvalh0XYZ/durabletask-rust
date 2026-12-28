//! Preserve opaque fields across protocol rewrites. The typed rewind policy
//! decides which records survive and which execution IDs to use.
use super::{Action, Event, OrchestratorRequest, OrchestratorResponse};
use anyhow::{Context as _, Result, ensure};
use prost::{
    Message,
    encoding::{
        DecodeContext, WireType, decode_key, decode_varint, encode_key, encode_varint, skip_field,
    },
};

#[derive(Message)]
struct Records {
    #[prost(bytes = "vec", repeated, tag = "3")]
    past: Vec<Vec<u8>>,
    #[prost(bytes = "vec", repeated, tag = "4")]
    new: Vec<Vec<u8>>,
}

fn append_field(out: &mut Vec<u8>, tag: u32, data: &[u8]) {
    encode_key(tag, WireType::LengthDelimited, out);
    encode_varint(data.len() as u64, out);
    out.extend_from_slice(data);
}

// Only descend into singular message fields on a fixed schema path. Leave
// unknown siblings, field order and unrelated length-delimited data untouched.
fn replace(mut bytes: &[u8], path: &[u32], value: &[u8]) -> Result<Vec<u8>> {
    let Some((&target, tail)) = path.split_first() else {
        return Ok(value.to_vec());
    };
    let mut out = Vec::with_capacity(bytes.len());
    let mut found = false;
    while !bytes.is_empty() {
        let before = bytes;
        let (tag, wire) = decode_key(&mut bytes)?;
        if tag == target {
            ensure!(
                !found && wire == WireType::LengthDelimited,
                "ambiguous rewind field {tag}"
            );
            found = true;
            let len = usize::try_from(decode_varint(&mut bytes)?)?;
            let (field, rest) = bytes
                .split_at_checked(len)
                .context("truncated rewind field")?;
            append_field(&mut out, tag, &replace(field, tail, value)?);
            bytes = rest;
        } else {
            skip_field(wire, tag, &mut bytes, DecodeContext::default())?;
            out.extend_from_slice(&before[..before.len() - bytes.len()]);
        }
    }
    if !found {
        append_field(&mut out, target, &replace(&[], tail, value)?);
    }
    Ok(out)
}

pub(super) fn encode(
    delivery: &[u8],
    request: &OrchestratorRequest,
    response: &OrchestratorResponse,
) -> Result<Vec<u8>> {
    let [action] = response.actions.as_slice() else {
        anyhow::bail!("expected one rewind action")
    };
    let Some(Action::RewindOrchestration(rewind)) = &action.orchestrator_action_type else {
        anyhow::bail!("missing rewind action")
    };
    let raw = Records::decode(delivery)?;
    let mut source = request
        .past_events
        .iter()
        .chain(&request.new_events)
        .zip(raw.past.iter().chain(&raw.new));
    let mut history = Vec::new();
    for retained in &rewind.new_history {
        let (original, bytes) = source
            .find(|(candidate, _)| {
                *candidate == retained
                    || matches!(
                        (&candidate.event_type, &retained.event_type),
                        (
                            Some(Event::ExecutionStarted(_)),
                            Some(Event::ExecutionStarted(_))
                        )
                    )
            })
            .context("rewind record missing from delivery")?;
        if let (Some(Event::ExecutionStarted(old)), Some(Event::ExecutionStarted(new))) =
            (&original.event_type, &retained.event_type)
        {
            let id = new
                .orchestration_instance
                .as_ref()
                .and_then(|i| i.execution_id.as_deref())
                .context("missing replacement execution ID")?;
            // HistoryEvent / executionStarted / orchestrationInstance / executionId / value.
            let mut updated = replace(bytes, &[3, 4, 2, 1], id.as_bytes())?;
            if old.parent_instance != new.parent_instance {
                let parent = new
                    .parent_instance
                    .as_ref()
                    .and_then(|p| p.orchestration_instance.as_ref())
                    .and_then(|i| i.execution_id.as_deref())
                    .context("missing replacement parent ID")?;
                updated = replace(&updated, &[3, 5, 4, 2, 1], parent.as_bytes())?;
            }
            append_field(&mut history, 1, &updated);
        } else {
            append_field(&mut history, 1, bytes);
        }
    }
    let encoded = replace(&response.encode_to_vec(), &[2, 9], &history)?;
    ensure!(
        OrchestratorResponse::decode(encoded.as_slice())? == *response,
        "wire rewind changed known fields"
    );
    Ok(encoded)
}
