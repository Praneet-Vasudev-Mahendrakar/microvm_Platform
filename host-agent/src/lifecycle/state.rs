
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize
)]
#[serde(rename_all = "snake_case")]
pub enum VmState {
    Pending,
    Creating,
    Booting,
    Ready,
    Running,
    Terminating,
    Terminated,
}

#[derive(Debug, Error)]
pub enum StateError {
    #[error("Invalid VM transition: {from:?} -> {to:?}")]
    InvalidTransition {
        from: VmState,
        to: VmState,
    },
}

impl VmState {
    pub fn can_transition_to(self, next: Self) -> bool {
        use VmState::*;

        matches!(
            (self, next),
            (Pending, Creating)
                | (Pending, Terminating)
                | (Creating, Booting)
                | (Creating, Terminating)
                | (Booting, Ready)
                | (Booting, Terminating)
                | (Ready, Running)
                | (Ready, Terminating)
                | (Running, Terminating)
                | (Terminating, Terminated)
        )
    }

    pub fn transition(self, next: Self) -> Result<Self, StateError> {
        if self.can_transition_to(next) {
            Ok(next)
        } else {
            Err(StateError::InvalidTransition {
                from: self,
                to: next,
            })
        }
    }
}

