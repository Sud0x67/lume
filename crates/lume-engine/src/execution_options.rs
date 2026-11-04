use lume_application::SnapshotCommand;

/// Opt-in durable deployment behavior. Frozen execution/checkpoint DTOs are unchanged.
#[derive(Clone, Debug, Default)]
pub struct ExecutionOptions {
    pub initial_checkpoint: bool,
    pub pin_source: bool,
    pub reconcile_only: bool,
    pub stop_before_input: Option<SnapshotCommand>,
}
