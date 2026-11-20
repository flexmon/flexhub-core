//! Template deduplication for log messages.
//!
//! Extracts templates from log messages using FlexDrain architecture
//! (Zero-copy byte lexer + Autonomous Prefix-Tree) replacing {VAR} placeholders.
//! Features adaptive pruning to gracefully handle chaotic unstructured log sources.

use ahash::AHashMap as HashMap;

/// A deduplication result for a single message.
#[derive(Debug, Clone)]
pub struct DedupResult {
    /// Template index in the dictionary.
    pub template_index: u32,
    /// Extracted variable values in order of appearance.
    pub params: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Token<'a> {
    Static(&'a str),
    Var(&'a str),
}

pub struct Tokenizer;

impl Tokenizer {
    #[inline]
    fn is_digit(c: u8) -> bool { c.is_ascii_digit() }
    
    #[inline]
    fn is_hex(c: u8) -> bool { c.is_ascii_hexdigit() }
    
    #[inline]
    fn is_word_char(c: u8) -> bool { c.is_ascii_alphanumeric() || c == b'_' }

    fn match_uuid(b: &[u8]) -> Option<usize> {
        if b.len() < 36 { return None; }
        let lens = [8, 4, 4, 4, 12];
        let mut pos = 0;
        for (i, &l) in lens.iter().enumerate() {
            if i > 0 {
                if b[pos] != b'-' { return None; }
                pos += 1;
            }
            for _ in 0..l {
                if !Self::is_hex(b[pos]) { return None; }
                pos += 1;
            }
        }
        Some(36)
    }

    fn match_ip(b: &[u8]) -> Option<usize> {
        let mut pos = 0;
        let mut dots = 0;
        while pos < b.len() {
            if Self::is_digit(b[pos]) {
                pos += 1;
            } else if b[pos] == b'.' {
                dots += 1;
                pos += 1;
            } else {
                break;
            }
        }
        if dots == 3 && pos >= 7 { 
            if pos < b.len() && b[pos] == b':' {
                let mut port_pos = pos + 1;
                while port_pos < b.len() && Self::is_digit(b[port_pos]) {
                    port_pos += 1;
                }
                if port_pos > pos + 1 {
                    return Some(port_pos);
                }
            }
            return Some(pos);
        }
        None
    }

    fn match_hex(b: &[u8], is_start_boundary: bool) -> Option<usize> {
        if !is_start_boundary { return None; }
        let mut pos = 0;
        while pos < b.len() && Self::is_hex(b[pos]) {
            pos += 1;
        }
        if pos >= 8 {
            let is_end_boundary = pos == b.len() || !Self::is_word_char(b[pos]);
            if is_end_boundary {
                return Some(pos);
            }
        }
        None
    }

    fn match_number(b: &[u8]) -> Option<usize> {
        let mut pos = 0;
        if b[pos] == b'-' { pos += 1; }
        if pos >= b.len() || !Self::is_digit(b[pos]) { return None; }
        
        while pos < b.len() && Self::is_digit(b[pos]) { pos += 1; }
        
        if pos < b.len() && b[pos] == b'.' {
            let mut dot_pos = pos + 1;
            if dot_pos < b.len() && Self::is_digit(b[dot_pos]) {
                while dot_pos < b.len() && Self::is_digit(b[dot_pos]) { dot_pos += 1; }
                pos = dot_pos;
            }
        }
        Some(pos)
    }

    pub fn lex(msg: &str) -> Vec<Token<'_>> {
        let b = msg.as_bytes();
        let mut tokens = Vec::new();
        let mut i = 0;
        let mut static_start = 0;

        while i < b.len() {
            let c = b[i];
            
            if Self::is_hex(c) || c == b'-' {
                let prev_c = if i > 0 { b[i - 1] } else { b' ' };
                let is_boundary = !Self::is_word_char(prev_c);

                let mut matched_len = None;
                
                if let Some(l) = Self::match_uuid(&b[i..]) {
                    matched_len = Some(l);
                } else if let Some(l) = Self::match_ip(&b[i..]) {
                    matched_len = Some(l);
                } else if let Some(l) = Self::match_hex(&b[i..], is_boundary) {
                    matched_len = Some(l);
                } else if let Some(l) = Self::match_number(&b[i..]) {
                    matched_len = Some(l);
                }

                if let Some(l) = matched_len {
                    if i > static_start {
                        let text = unsafe { std::str::from_utf8_unchecked(&b[static_start..i]) };
                        tokens.push(Token::Static(text));
                    }
                    let var_text = unsafe { std::str::from_utf8_unchecked(&b[i..i+l]) };
                    tokens.push(Token::Var(var_text));
                    i += l;
                    static_start = i;
                    continue;
                }
            }
            i += 1;
        }

        if static_start < b.len() {
            let text = unsafe { std::str::from_utf8_unchecked(&b[static_start..]) };
            tokens.push(Token::Static(text));
        }

        tokens
    }
}

#[derive(Default)]
struct DrainNode {
    children: HashMap<String, Box<DrainNode>>,
    template_index: Option<u32>,
}

impl DrainNode {
    fn get_child(&self, step: &str) -> Option<&DrainNode> {
        self.children.get(step).map(|b| b.as_ref())
    }
}

/// Template deduplicator — extracts structure from variable log messages.
pub struct TemplateDedup {
    root: DrainNode,
    templates: Vec<String>,
    total_logs: usize,
    chaotic_mode: bool,
    unstructured_idx: Option<u32>,
}

impl TemplateDedup {
    pub fn new() -> Self {
        Self {
            root: DrainNode::default(),
            templates: Vec::new(),
            total_logs: 0,
            chaotic_mode: false,
            unstructured_idx: None,
        }
    }

    /// Extract template and parameters from a message.
    pub fn dedup(&mut self, message: &str) -> DedupResult {
        self.total_logs += 1;

        let tokens = Tokenizer::lex(message);
        let mut params = Vec::with_capacity(4);

        for t in &tokens {
            if let Token::Var(v) = t {
                params.push(v.to_string());
            }
        }

        // Fast zero-copy read traversal
        let mut curr = &self.root;
        let mut traverse_ok = true;

        for t in &tokens {
            let step = match t {
                Token::Static(s) => *s,
                Token::Var(_) => "{VAR}",
            };
            if let Some(next) = curr.get_child(step) {
                curr = next;
            } else {
                traverse_ok = false;
                break;
            }
        }

        if traverse_ok {
            if let Some(idx) = curr.template_index {
                return DedupResult { template_index: idx, params };
            }
        }

        // --- Slow path: create new template ---

        // Adaptive Pruning Check
        // If dictionary > 2000 and ratio is awful (< 5 logs per template), enter chaotic mode
        if !self.chaotic_mode && self.templates.len() > 2000 {
            if (self.total_logs as f64 / self.templates.len() as f64) < 5.0 {
                self.chaotic_mode = true;
                let idx = self.templates.len() as u32;
                self.templates.push("[UNSTRUCTURED_LOG]".to_string());
                self.unstructured_idx = Some(idx);
            }
        }

        if self.chaotic_mode {
            return DedupResult {
                template_index: self.unstructured_idx.unwrap(),
                params: vec![message.to_string()], // Whole message becomes the param
            };
        }

        // Build new path
        let mut curr_mut = &mut self.root;
        let mut template_str = String::with_capacity(message.len());

        for t in &tokens {
            let step = match t {
                Token::Static(s) => {
                    template_str.push_str(s);
                    *s
                },
                Token::Var(_) => {
                    template_str.push_str("{VAR}");
                    "{VAR}"
                },
            };
            curr_mut = curr_mut.children.entry(step.to_string()).or_insert_with(|| Box::new(DrainNode::default()));
        }

        let new_idx = self.templates.len() as u32;
        curr_mut.template_index = Some(new_idx);
        self.templates.push(template_str);

        DedupResult {
            template_index: new_idx,
            params,
        }
    }

    /// Recompose a message from template index + parameters.
    pub fn recompose(&self, template_index: u32, params: &[String]) -> Option<String> {
        if self.chaotic_mode && Some(template_index) == self.unstructured_idx {
            return params.get(0).cloned();
        }

        let template = self.templates.get(template_index as usize)?;
        let mut result = template.clone();
        for param in params {
            result = result.replacen("{VAR}", param, 1);
        }
        Some(result)
    }

    /// Number of unique templates discovered.
    pub fn template_count(&self) -> usize {
        self.templates.len()
    }

    /// Get a template by index.
    pub fn template(&self, index: u32) -> Option<&str> {
        self.templates.get(index as usize).map(|s| s.as_str())
    }

    /// Get all templates.
    pub fn templates(&self) -> &[String] {
        &self.templates
    }

    /// Reset the deduplicator (e.g., at window boundaries).
    pub fn reset(&mut self) {
        self.root = DrainNode::default();
        self.templates.clear();
        self.total_logs = 0;
        self.chaotic_mode = false;
        self.unstructured_idx = None;
    }
}

impl Default for TemplateDedup {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_identical_messages_same_template() {
        let mut dedup = TemplateDedup::new();

        let r1 = dedup.dedup("Connection from 10.0.1.5:8080 accepted");
        let r2 = dedup.dedup("Connection from 192.168.1.1:9090 accepted");

        assert_eq!(r1.template_index, r2.template_index, "Same structure should produce same template");
        assert_eq!(dedup.template_count(), 1);

        // Parameters should differ
        assert_eq!(r1.params, vec!["10.0.1.5:8080"]);
        assert_eq!(r2.params, vec!["192.168.1.1:9090"]);
    }

    #[test]
    fn test_different_structures_different_templates() {
        let mut dedup = TemplateDedup::new();

        let r1 = dedup.dedup("Connection from 10.0.1.5 accepted");
        let r2 = dedup.dedup("Request processed in 42ms");

        assert_ne!(r1.template_index, r2.template_index);
        assert_eq!(dedup.template_count(), 2);
    }

    #[test]
    fn test_recompose_lossless() {
        let mut dedup = TemplateDedup::new();
        let original = "Connection from 10.0.1.5:8080 processed 1234 bytes in 42ms";

        let result = dedup.dedup(original);
        let recomposed = dedup.recompose(result.template_index, &result.params).unwrap();

        assert_eq!(recomposed, original, "Recomposition must be lossless");
    }

    #[test]
    fn test_uuid_extraction() {
        let mut dedup = TemplateDedup::new();

        let r1 = dedup.dedup("Request a1b2c3d4-e5f6-7890-abcd-ef1234567890 completed");
        let r2 = dedup.dedup("Request ff00ff00-1111-2222-3333-444444444444 completed");

        assert_eq!(r1.template_index, r2.template_index);
        assert_eq!(r1.params, vec!["a1b2c3d4-e5f6-7890-abcd-ef1234567890"]);
        assert_eq!(r2.params, vec!["ff00ff00-1111-2222-3333-444444444444"]);
    }

    #[test]
    fn test_ten_identical_messages_one_template() {
        let mut dedup = TemplateDedup::new();

        for i in 0..10 {
            let msg = format!("Error on host 10.0.1.{}: connection refused port {}", i, 8000 + i);
            let result = dedup.dedup(&msg);
            assert_eq!(result.template_index, 0);
        }

        assert_eq!(dedup.template_count(), 1, "10 structurally identical messages → 1 template");
    }

    #[test]
    fn test_recompose_round_trip_with_uuid() {
        let mut dedup = TemplateDedup::new();
        let original = "Task a1b2c3d4-e5f6-7890-abcd-ef1234567890 started on 10.0.1.5 with 256 workers";

        let result = dedup.dedup(original);
        let recomposed = dedup.recompose(result.template_index, &result.params).unwrap();

        assert_eq!(recomposed, original);
    }

    #[test]
    fn test_message_with_no_variables() {
        let mut dedup = TemplateDedup::new();
        let original = "Starting server initialization";

        let result = dedup.dedup(original);
        assert!(result.params.is_empty());
        assert_eq!(dedup.recompose(result.template_index, &result.params).unwrap(), original);
    }

    #[test]
    fn test_reset_clears_state() {
        let mut dedup = TemplateDedup::new();
        dedup.dedup("Test message 123");
        assert_eq!(dedup.template_count(), 1);

        dedup.reset();
        assert_eq!(dedup.template_count(), 0);
    }
}
