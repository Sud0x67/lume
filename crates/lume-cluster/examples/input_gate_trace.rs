//! Acceptance probe for transport-independent progress traces, not a SQL API.
use lume_core::*;
use serde_json::{Value as Json, json};
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1).ok_or("expected trace JSON path")?;
    let traces: Vec<Json> = serde_json::from_slice(&std::fs::read(path)?)?;
    let mut results = vec![];
    for trace in traces {
        let count = trace["channels"].as_u64().ok_or("channels")? as u32;
        let mut gate = InputGate::new(&(0..count).collect::<Vec<_>>())?;
        let mut sequence = vec![1; count as usize];
        let mut position = vec![0; count as usize];
        for channel in 0..count {
            gate.accept(
                channel,
                &InputEvent {
                    sequence: 1,
                    record_position: 0,
                    rows: 0,
                    batch_last: true,
                    watermark: None,
                    kind: InputEventKind::Ready,
                },
            )?;
        }
        gate.initial_cut()?;
        let mut outputs = vec![];
        for op in trace["events"].as_array().ok_or("events")? {
            let channel = op["channel"].as_u64().ok_or("channel")? as usize;
            let kind = match op["kind"].as_str().ok_or("kind")? {
                "data" => {
                    position[channel] += 1;
                    InputEventKind::Data
                }
                "progress" => InputEventKind::Progress,
                "idle" => InputEventKind::Idle,
                _ => return Err("unknown progress trace event".into()),
            };
            sequence[channel] += 1;
            let event = InputEvent {
                sequence: sequence[channel],
                record_position: position[channel],
                rows: u64::from(matches!(kind, InputEventKind::Data)),
                batch_last: true,
                watermark: op["watermark"].as_i64(),
                kind,
            };
            gate.accept(channel as u32, &event)?;
            let progress = gate.progress();
            outputs.push(json!({"watermark":progress.watermark.filter(|w|*w!=i64::MIN),"idle":progress.idle}));
        }
        results.push(json!({"id":trace["id"],"outputs":outputs}));
    }
    println!("{}", serde_json::to_string(&results)?);
    Ok(())
}
