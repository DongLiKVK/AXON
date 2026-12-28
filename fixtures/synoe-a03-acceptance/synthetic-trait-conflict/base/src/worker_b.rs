pub struct StrictWorkerPolicy {
    pub prefix: &'static str,
}

impl StrictWorkerPolicy {
    pub fn matches_prefix(&self, task_id: &str) -> bool {
        !task_id.trim().is_empty() && task_id.starts_with(self.prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_strict_prefix_helper() {
        let policy = StrictWorkerPolicy { prefix: "synoe-" };
        assert!(policy.matches_prefix("synoe-a03"));
        assert!(!policy.matches_prefix("other-a03"));
        assert!(!policy.matches_prefix("   "));
    }
}
