use rowvane_core::{
    durable::{DecimalU64, Id},
    storage::{CheckpointProfile, CheckpointTrigger, CheckpointVerification},
};
use serde::{Deserialize, Serialize};

pub(crate) const ROUTE: &str = "/api/v1/admin/checkpoints";
pub(crate) const CAPABILITY: &str = "checkpoint_profile";

#[derive(Deserialize, Serialize)]
pub(crate) struct Observation {
    pub(crate) instance_id: Id,
    pub(crate) run_id: Id,
    pub(crate) published_commit: DecimalU64,
    pub(crate) checkpoint: Location,
    #[serde(deserialize_with = "Option::deserialize")]
    pub(crate) profile: Option<Profile>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Location {
    pub(crate) cut: DecimalU64,
    pub(crate) generation: DecimalU64,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) include_profile: bool,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Trigger {
    Manual,
    Automatic,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Verification {
    Digest,
    Reconstructed,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Profile {
    pub(crate) cut: DecimalU64,
    pub(crate) generation: DecimalU64,
    pub(crate) trigger: Trigger,
    pub(crate) already_current: bool,
    elapsed_nanos: DecimalU64,
    phases: Phases,
}

#[derive(Deserialize, Serialize)]
struct Phases {
    prepare_nanos: DecimalU64,
    pending_retirement_nanos: Option<DecimalU64>,
    retained_verify_nanos: Option<DecimalU64>,
    candidate: Option<Candidate>,
    publish_nanos: Option<DecimalU64>,
    retire_nanos: Option<DecimalU64>,
}

#[derive(Deserialize, Serialize)]
struct Candidate {
    write_nanos: Option<DecimalU64>,
    verify_nanos: DecimalU64,
    verification: Verification,
}

impl From<&CheckpointProfile> for Profile {
    fn from(profile: &CheckpointProfile) -> Self {
        let decimal = DecimalU64::new;
        let phases = &profile.phases;
        Self {
            cut: decimal(profile.cut),
            generation: decimal(profile.generation),
            trigger: match profile.trigger {
                CheckpointTrigger::Manual => Trigger::Manual,
                CheckpointTrigger::Automatic => Trigger::Automatic,
            },
            already_current: profile.already_current,
            elapsed_nanos: decimal(profile.elapsed_nanos),
            phases: Phases {
                prepare_nanos: decimal(phases.prepare_nanos),
                pending_retirement_nanos: phases.pending_retirement_nanos.map(decimal),
                retained_verify_nanos: phases.retained_verify_nanos.map(decimal),
                candidate: phases.candidate.as_ref().map(|candidate| Candidate {
                    write_nanos: candidate.write_nanos.map(decimal),
                    verify_nanos: decimal(candidate.verify_nanos),
                    verification: match candidate.verification {
                        CheckpointVerification::Digest => Verification::Digest,
                        CheckpointVerification::Reconstructed => Verification::Reconstructed,
                    },
                }),
                publish_nanos: phases.publish_nanos.map(decimal),
                retire_nanos: phases.retire_nanos.map(decimal),
            },
        }
    }
}

impl Profile {
    pub(crate) fn valid(&self) -> bool {
        let phases = &self.phases;
        let candidate = phases.candidate.as_ref();
        let shape_matches = if self.already_current {
            candidate.is_none() && phases.publish_nanos.is_none()
        } else {
            candidate.is_some()
                && phases.publish_nanos.is_some()
                && phases.retained_verify_nanos.is_some()
        };
        if self.generation.get() == 0 || !shape_matches {
            return false;
        }
        [
            Some(phases.prepare_nanos),
            phases.pending_retirement_nanos,
            phases.retained_verify_nanos,
            candidate.and_then(|candidate| candidate.write_nanos),
            candidate.map(|candidate| candidate.verify_nanos),
            phases.publish_nanos,
            phases.retire_nanos,
        ]
        .into_iter()
        .flatten()
        .map(|phase| u128::from(phase.get()))
        .sum::<u128>()
            <= u128::from(self.elapsed_nanos.get())
    }
}
