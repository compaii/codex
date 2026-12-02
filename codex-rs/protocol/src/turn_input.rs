//! Turn-input request and result types shared by Core's submission APIs.

use crate::AgentPath;
use crate::models::ResponseItem;
use crate::protocol::AdditionalContextEntry;
use crate::protocol::InterAgentCommunication;
use crate::protocol::NonSteerableTurnKind;
use crate::protocol::ThreadSettingsOverrides;
use crate::protocol::W3cTraceContext;
use crate::user_input::UserInput;
use codex_utils_absolute_path::AbsolutePathBuf;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::HashMap;
use ts_rs::TS;

/// Result of stopping an unfinished root turn so another worker can recover it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SuspendTurnOutcome {
    Suspended { turn_id: String },
    NotActive,
    UnsupportedTask,
}

/// Input consumed by a regular turn.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum TurnInput {
    UserInput {
        content: Vec<UserInput>,
        client_id: Option<String>,
    },
    ResponseItem(ResponseItem),
    AnnotatedResponseItem(AnnotatedResponseItem),
    InterAgentCommunication(InterAgentCommunication),
}

/// A Responses API item with caller-supplied, harness-only annotations.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AnnotatedResponseItem {
    pub item: ResponseItem,
    #[serde(default)]
    pub annotations: ResponseItemAnnotations,
}

/// Public annotations accepted by Core; internal history metadata stays private.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseItemAnnotations {
    /// Request compaction retention for a function-call output.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retain: bool,
}

/// One turn input and the context that follows it through submission.
///
/// Callers choose start-or-steer, idle-start, or steer-only behavior through
/// the corresponding `CodexThread` method.
#[derive(Clone, Debug)]
pub struct TurnInputRequest {
    pub input: TurnInput,
    /// Optional host-assigned UUID for the Responses message created from [`TurnInput::UserInput`].
    /// Ignored for all other inputs, including raw user-role Responses items.
    pub user_item_uuid: Option<uuid::Uuid>,
    pub thread_settings: ThreadSettingsOverrides,
    pub start: TurnStartOptions,
    pub additional_context: BTreeMap<String, AdditionalContextEntry>,
    pub responsesapi_client_metadata: ResponsesApiClientMetadataUpdate,
    pub trace: Option<W3cTraceContext>,
}

/// An optional replacement followed by a patch to the turn's client metadata.
#[derive(Clone, Debug, Default)]
pub struct ResponsesApiClientMetadataUpdate {
    /// Replaces the existing map, including when empty.
    pub replacement: Option<HashMap<String, String>>,
    /// Adds or overwrites keys without removing other entries.
    pub patch: Option<HashMap<String, String>>,
}

/// Attribution retained across recovery, sleep, and model-context compaction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema, TS)]
pub struct TurnAttribution {
    /// Retained only to prevent recovery from reconstructing a spent allocation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inference_allowance: Option<Box<TurnInferenceAllowance>>,
    pub turn_id: String,
    pub turn_trigger: Option<String>,
    pub parent_turn_id: Option<String>,
    pub initiating_agent_path: Option<AgentPath>,
    pub root_turn_id: Option<String>,
}

impl TurnAttribution {
    /// Restores provenance without changing the thread's execution settings.
    pub fn start_options(&self) -> TurnStartOptions {
        TurnStartOptions {
            inference_allowance: self.inference_allowance.as_deref().cloned(),
            turn_trigger: self.turn_trigger.clone(),
            parent_turn_id: self.parent_turn_id.clone(),
            initiating_agent_path: self.initiating_agent_path.clone(),
            root_turn_id: self.root_turn_id.clone(),
            ..Default::default()
        }
    }
}

/// Request to resume sampling for an interrupted regular turn.
///
/// Sampling restarts under `turn_id`, which must be the ID already recorded
/// for that turn.
#[derive(Clone, Debug)]
pub struct RecoverTurnRequest {
    pub turn_id: String,
    pub thread_settings: ThreadSettingsOverrides,
    pub trace: Option<W3cTraceContext>,
    /// Program recorded in the interrupted turn's persisted context.
    pub cyber_access_program: Option<CyberAccessProgram>,
}

impl TurnInputRequest {
    /// Creates turn input that can be passed to one of the submission methods.
    pub fn new(input: TurnInput) -> Self {
        Self {
            input,
            user_item_uuid: None,
            thread_settings: ThreadSettingsOverrides::default(),
            start: TurnStartOptions::default(),
            additional_context: BTreeMap::new(),
            responsesapi_client_metadata: ResponsesApiClientMetadataUpdate::default(),
            trace: None,
        }
    }

    /// Creates ordinary user input without a client-provided message id.
    pub fn user_input(content: Vec<UserInput>) -> Self {
        Self::new(TurnInput::UserInput {
            content,
            client_id: None,
        })
    }

    /// Persistent thread settings applied when Core accepts this input.
    ///
    /// Settings are applied for both `Started` and `Steered`. A steered input
    /// cannot change its already-active turn context, so those settings apply
    /// to subsequent turns. `NotSubmitted` leaves them unapplied.
    pub fn with_thread_settings(mut self, thread_settings: ThreadSettingsOverrides) -> Self {
        self.thread_settings = thread_settings;
        self
    }

    /// Options for new turns, also consulted for input provenance and active-turn
    /// compatibility when steering.
    pub fn on_start(mut self, start: TurnStartOptions) -> Self {
        self.start = start;
        self
    }

    /// Context merged whether this request starts or steers.
    pub fn with_additional_context(
        mut self,
        additional_context: BTreeMap<String, AdditionalContextEntry>,
    ) -> Self {
        self.additional_context = additional_context;
        self
    }

    /// Replaces Responses client metadata whether this request starts or steers.
    pub fn with_responses_metadata(
        mut self,
        responsesapi_client_metadata: Option<HashMap<String, String>>,
    ) -> Self {
        self.responsesapi_client_metadata.replacement = responsesapi_client_metadata;
        self
    }

    /// Adds or overwrites Responses client metadata entries after any replacement.
    pub fn with_responses_metadata_patch(
        mut self,
        responsesapi_client_metadata_patch: Option<HashMap<String, String>>,
    ) -> Self {
        self.responsesapi_client_metadata.patch = responsesapi_client_metadata_patch;
        self
    }

    /// Trace context used when this request crosses the session loop.
    pub fn with_trace(mut self, trace: Option<W3cTraceContext>) -> Self {
        self.trace = trace;
        self
    }
}

/// How Core should route submitted turn input.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TurnInputMode {
    /// Start a regular turn when idle, otherwise steer the active regular turn.
    StartOrSteer,
    /// Start only when the thread is idle.
    StartIfIdle,
    /// Start a fresh internal automatic turn only after this exact idle checkpoint.
    /// Unlike recovery, it inherits no execution allowance or continuation chain.
    StartIfIdleAfter { expected_previous_turn_id: String },
    /// Start an internal continuation when idle.
    /// Reject if another task has started since the expected previous turn.
    ContinueIfIdle { expected_previous_turn_id: String },
    /// Steer only if this exact turn is active.
    Steer { expected_turn_id: String },
}

/// Requested cyber treatment for an OpenAI model turn.
/// Authorization and model-tier restrictions remain server-owned.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "snake_case")]
#[ts(rename_all = "snake_case")]
pub enum CyberAccessProgram {
    Standard,
    DaybreakBlue,
    DaybreakRed,
}

/// A durably reserved allocation for one physical execution. This is not an
/// account grant. Never reconstruct it to recover accepted or uncertain work.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TurnInferenceAllowance {
    pub max_provider_attempts: u32,
    pub max_request_bytes: u32,
    pub deadline_unix_ms: i64,
}

/// Explicit per-execution Code Mode limits, captured without changing thread data.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TurnCodeModeLimits {
    pub max_heap_size_bytes: u64,
    pub max_yield_time_ms: u64,
}

/// Aggregate host-selected Linux limits for one physical execution, never a grant.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TurnProcessLimits {
    pub memory_bytes: u64,
    pub cpu_percent: u32,
    pub tasks: u32,
    /// Optional pre-provisioned bounded filesystem; this selection grants no access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub writable_storage: Option<TurnWritableStorageLimits>,
}

/// An operator-owned filesystem, not a directory size estimate or mount command.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TurnWritableStorageLimits {
    pub root: AbsolutePathBuf,
    pub max_bytes: u64,
}

/// Options for the new-turn branch of a submission.
///
/// Core only records these options when input starts a turn. When input steers,
/// `final_output_json_schema` is a compatibility requirement: Core only
/// accepts the steer if the active turn already uses the same schema. For
/// child input, Core also compares root lineage to detect ambiguity.
#[derive(Clone, Debug, Default)]
pub struct TurnStartOptions {
    /// Optional aggregate process owner; requires the complete bounded host selection.
    pub process_limits: Option<TurnProcessLimits>,
    /// Transient host selection; never replaces inherited thread extension data.
    pub code_mode_limits: Option<TurnCodeModeLimits>,
    /// Host-only explicit shell policy for this bounded execution, not thread state.
    /// Requires a permission ceiling; parent inheritance and login profiles are disabled.
    pub command_environment_policy: Option<crate::config_types::ShellEnvironmentPolicy>,
    /// Resolved host-only permission ceiling for one bounded turn. Requires an
    /// explicit tool ceiling; this never changes persistent thread permissions.
    pub permission_ceiling: Option<crate::models::PermissionProfile>,
    /// Suppress hook execution for this physical turn; requires bounded
    /// idle-only admission and complete host permission and tool ceilings.
    pub suppress_hooks: bool,
    /// Host-only, turn-local tool ceiling. None preserves the session policy;
    /// an empty vector permits no tools. Requires an already reserved allowance.
    /// This is not an execution sandbox or credential-isolation claim.
    pub tool_ceiling: Option<Vec<crate::ToolName>>,
    /// Host-only reservation for this physical turn; never a sticky thread setting.
    pub provider_attempt_gate: Option<crate::provider_attempt::ProviderAttemptGateSelection>,
    /// Finite already-reserved inference limits for this physical execution only.
    pub inference_allowance: Option<TurnInferenceAllowance>,
    /// Source classification for this request. Recorded on new turns and captured
    /// as input provenance when steering, without changing the active turn's trigger.
    pub turn_trigger: Option<String>,
    /// Structured-output schema for a new turn. When steering, Core rejects
    /// the input if the active turn uses a different schema.
    pub final_output_json_schema: Option<Value>,
    /// Service tier for a new turn, without changing the thread's preference.
    pub service_tier: Option<String>,
    /// Parent turn lineage recorded if this request starts a new turn.
    pub parent_turn_id: Option<String>,
    /// Agent owning the parent turn, retained when recovering delegated work.
    pub initiating_agent_path: Option<AgentPath>,
    /// Causal root turn lineage recorded if this request starts a new turn.
    pub root_turn_id: Option<String>,
    /// Explicit cyber treatment for this turn. Omission preserves the backend's
    /// automatic behavior.
    pub cyber_access_program: Option<CyberAccessProgram>,
}

/// What Core did with input submitted through `start_or_steer_turn`.
///
/// Started and Steered only mean Core accepted the input for turn processing. They
/// do not wait for user-prompt hooks, updating the in-memory model context,
/// rollout persistence, or sampling. The returned root is the accepted turn's
/// resolved causal root, including when steering preserves an existing turn.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TurnInputSubmission {
    /// Core started a turn. Persistent thread settings and start options were applied.
    Started {
        turn_id: String,
        root_turn_id: String,
    },
    /// Core steered an active turn. Persistent thread settings were applied for
    /// subsequent turns. No new turn was created, so lineage metadata was not
    /// recorded. If the request included `final_output_json_schema`, the active
    /// turn already used the same schema.
    Steered {
        turn_id: String,
        root_turn_id: String,
    },
    /// Core rejected the input without applying settings or start options.
    NotSubmitted { reason: NotSubmittedReason },
}

/// What Core did with input submitted only for an idle turn start.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StartIfIdleSubmission {
    /// Core started a turn. Persistent thread settings and start options were applied.
    Started {
        turn_id: String,
        root_turn_id: String,
    },
    /// Core rejected the input without applying settings or start options.
    NotSubmitted { reason: NotSubmittedReason },
}

/// What Core did with input submitted only for steering.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SteerSubmission {
    /// Core steered an active turn. Persistent thread settings were applied for
    /// subsequent turns.
    Steered { turn_id: String },
    /// Core rejected the input without applying settings.
    NotSubmitted { reason: NotSubmittedReason },
}

/// Why Core did not accept submitted turn input for turn processing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NotSubmittedReason {
    /// New work superseded the expected previous turn of an internal continuation.
    Superseded,

    /// The host is draining and no longer permits new regular turns.
    ServerDraining,

    /// `start_turn_if_idle` found an active turn.
    NotIdle,

    /// `start_turn_if_idle` yielded to higher-priority trigger-turn mailbox input.
    PendingTriggerTurn,

    /// `start_turn_if_idle` received automatic non-user input for a turn that
    /// would run in Plan mode.
    PlanMode,

    /// `steer_turn` found no active turn.
    NoActiveTurn,

    /// `steer_turn` found a different active turn.
    ExpectedTurnMismatch { expected: String, actual: String },

    /// `start_or_steer_turn` or `steer_turn` found an active turn that does not accept steering.
    ActiveTurnNotSteerable { turn_kind: NonSteerableTurnKind },

    /// `start_or_steer_turn` or `steer_turn` required a final output schema
    /// that differs from the active turn's schema.
    ActiveTurnOutputSchemaMismatch,

    /// `start_or_steer_turn` or `steer_turn` reached a steering path with empty user input.
    EmptyInput,
}
