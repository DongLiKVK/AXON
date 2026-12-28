pub trait DispatchPolicy {
    fn evaluate(&self, task_id: &str) -> bool;
}

pub struct DefaultPolicy;

impl DispatchPolicy for DefaultPolicy {
    fn evaluate(&self, task_id: &str) -> bool {
        !task_id.trim().is_empty()
    }
}

pub fn run_default_policy(task_id: &str) -> bool {
    DefaultPolicy.evaluate(task_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_default_policy_accepts_non_empty() {
        let policy = DefaultPolicy;
        assert!(policy.evaluate("task-1"));
        assert!(run_default_policy("synoe-a03"));
    }

    #[test]
    fn inline_default_policy_rejects_blank() {
        let policy = DefaultPolicy;
        assert!(!policy.evaluate(""));
        assert!(!run_default_policy("   \t\n"));
    }
}
