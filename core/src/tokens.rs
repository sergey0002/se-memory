//! Token estimation traits and v1 heuristic estimator (task 19, audit B6).
//!
//! A precise Claude/OpenAI tokenizer is not available offline and tokenizers
//! differ per model, so v1 is an explicitly marked estimate: `metadata`
//! carries `token_estimator = "heuristic_v1"` and `token_estimated = true`.
//! Budget packing must treat the estimate conservatively (the heuristic
//! intentionally overestimates slightly for mixed Russian/English/code text).

use serde_json::{Value, json};

/// Pluggable per-message token estimator. Future implementations may wrap a
/// model-specific tokenizer without changing the tailer/derive pipeline.
pub trait TokenEstimator: Send + Sync {
    fn name(&self) -> &str;
    /// Estimate tokens for `text`. Callers must not present this as exact.
    fn estimate(&self, text: &str) -> usize;
}

/// Conservative v1 heuristic calibrated on mixed Russian/English/code
/// transcript fixtures: ~4 chars/token for ASCII/code, ~2.5 chars/token for
/// Cyrillic, plus a small word-boundary margin.
#[derive(Debug, Clone, Copy, Default)]
pub struct HeuristicTokenEstimator;

impl HeuristicTokenEstimator {
    pub fn new() -> Self {
        Self
    }

    /// Metadata fragment attached to derived messages.
    pub fn metadata(&self) -> Value {
        json!({
            "token_estimator": self.name(),
            "token_estimated": true,
            "token_estimate_safety_margin": true,
        })
    }
}

impl TokenEstimator for HeuristicTokenEstimator {
    fn name(&self) -> &str {
        "heuristic_v1"
    }

    fn estimate(&self, text: &str) -> usize {
        if text.trim().is_empty() {
            return 0;
        }
        let chars = text.chars().count();
        let cyrillic = text
            .chars()
            .filter(|ch| matches!(*ch as u32, 0x0400..=0x052F))
            .count();
        let other = chars.saturating_sub(cyrillic);
        let words = text.split_whitespace().count();
        let mut approx = (other as f64 / 4.0) + (cyrillic as f64 / 2.5) + (words as f64 * 0.15);
        // Punctuation/code-heavy text tends to split into more tokens.
        let punctuation = text
            .chars()
            .filter(|ch| !ch.is_alphanumeric() && !ch.is_whitespace())
            .count();
        approx += punctuation as f64 * 0.05;
        (approx.ceil() as usize).max(1)
    }
}

/// Coarse salience heuristic (`decision > user > assistant > tool_noise`).
/// Repeated/duplicate tool outputs are deliberately almost zero.
pub fn salience_for(role: &str, kind: &str, duplicate: bool) -> f64 {
    if duplicate {
        return 0.02;
    }
    match (role, kind) {
        ("assistant", "decision") => 0.95,
        (_, "decision") => 0.9,
        ("user", _) => 0.8,
        ("assistant", "tool_use") => 0.35,
        ("assistant", _) => 0.65,
        ("tool", "attachment") => 0.25,
        ("tool", "system") => 0.15,
        ("tool", _) => 0.2,
        _ => 0.4,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heuristic_estimator_calibrates_on_fixture_samples() {
        let estimator = HeuristicTokenEstimator::new();
        assert_eq!(estimator.name(), "heuristic_v1");
        assert_eq!(estimator.estimate(""), 0);
        assert_eq!(estimator.estimate("   \n"), 0);
        // Short English sentence: reasonable range, never zero.
        let english = estimator.estimate("hello world this is a test");
        assert!((4..=12).contains(&english), "english={english}");
        // Russian text is estimated with Cyrillic calibration (more tokens/char).
        let russian = estimator.estimate("Привет мир это проверка оценки токенов");
        assert!((6..=20).contains(&russian), "russian={russian}");
        assert!(russian >= english);
        // Code-heavy text gets a small punctuation margin.
        let code = estimator.estimate("fn main() { println!(\"hi\"); }");
        assert!((6..=20).contains(&code), "code={code}");
        let meta = estimator.metadata();
        assert_eq!(meta["token_estimated"], true);
        assert_eq!(meta["token_estimator"], "heuristic_v1");
    }

    #[test]
    fn salience_orders_decision_above_tool_noise() {
        let decision = salience_for("assistant", "decision", false);
        let user = salience_for("user", "message", false);
        let tool = salience_for("tool", "tool_result", false);
        let duplicate = salience_for("tool", "tool_result", true);
        assert!(decision > user && user > tool && tool > duplicate);
    }
}
