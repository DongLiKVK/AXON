use axon_pool_transport::http::ToolCall;

pub const MAX_LOOP_NUDGES: u32 = 2;
pub const ZERO_PROGRESS_SPIN_TURNS: u32 = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoopGuardAction {
    Continue,
    Nudge(String),
    Abort(String),
}

#[derive(Debug, Default)]
pub struct WriterLoopGuard {
    last_signature: Option<String>,
    repeat_streak: u32,
    read_only_spin: u32,
    last_edits_applied: usize,
    nudges_sent: u32,
}

impl WriterLoopGuard {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn nudges_sent(&self) -> u32 {
        self.nudges_sent
    }

    pub fn observe_turn(
        &mut self,
        tool_calls: &[ToolCall],
        edits_applied: usize,
    ) -> LoopGuardAction {
        if tool_calls.is_empty() {
            return LoopGuardAction::Continue;
        }

        let sig = tool_calls
            .iter()
            .map(|c| format!("{}:{}", c.function.name.trim(), c.function.arguments.trim()))
            .collect::<Vec<_>>()
            .join("|");

        if edits_applied > self.last_edits_applied {
            self.repeat_streak = 0;
            self.read_only_spin = 0;
            self.last_edits_applied = edits_applied;
            self.last_signature = Some(sig);
            return LoopGuardAction::Continue;
        }

        let all_non_mutating = tool_calls.iter().all(|c| {
            !matches!(
                c.function.name.as_str(),
                "edit_file" | "write_file" | "run_verify"
            )
        });
        if self.last_signature.as_deref() == Some(sig.as_str()) {
            self.repeat_streak = self.repeat_streak.saturating_add(1);
        } else {
            self.repeat_streak = 1;
            self.last_signature = Some(sig);
        }

        if all_non_mutating && edits_applied == 0 {
            self.read_only_spin = self.read_only_spin.saturating_add(1);
        } else {
            self.read_only_spin = 0;
        }

        if self.repeat_streak >= 2 || self.read_only_spin >= ZERO_PROGRESS_SPIN_TURNS {
            if self.nudges_sent < MAX_LOOP_NUDGES {
                self.nudges_sent += 1;
                self.repeat_streak = 0;
                self.read_only_spin = 0;
                return LoopGuardAction::Nudge(
                    "Stop repeating the same inspection or tool calls without making progress. Switch approach now and apply the concrete change to ownedFiles with edit_file or write_file.".to_string(),
                );
            }
            return LoopGuardAction::Abort(
                "repeated tool loop with no edits after recovery nudges".to_string(),
            );
        }

        LoopGuardAction::Continue
    }
}
