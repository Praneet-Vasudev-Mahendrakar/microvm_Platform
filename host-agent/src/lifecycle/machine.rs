
#[cfg(test)]
mod tests {
    use super::super::state::VmState::*;

    #[test]
    fn valid_creation_flow() {
        assert!(Pending.can_transition_to(Creating));
        assert!(Creating.can_transition_to(Booting));
        assert!(Booting.can_transition_to(Ready));
        assert!(Ready.can_transition_to(Running));
    }

    #[test]
    fn valid_termination_flow() {
        assert!(Running.can_transition_to(Terminating));
        assert!(Terminating.can_transition_to(Terminated));
    }

    #[test]
    fn cannot_skip_booting() {
        assert!(!Creating.can_transition_to(Ready));
    }

    #[test]
    fn terminated_is_terminal() {
        assert!(!Terminated.can_transition_to(Pending));
        assert!(!Terminated.can_transition_to(Creating));
    }

    #[test]
    fn pending_can_be_cancelled() {
        assert!(Pending.can_transition_to(Terminating));
    }
}

