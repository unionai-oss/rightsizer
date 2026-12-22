//! Minimal byte-range text edits for YAML/JSON scalar fields
//! (preserving surrounding comments and formatting; plugins.md §2).

use rightsizer_plugin::TextEdit;

fn is_scalar_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'+')
}

/// Extract the immediate JSON scalar value slice (within `after`, which starts
/// right after `:`) so compact single-line JSON never scans across sibling keys
/// or truncates on `#` inside strings.
fn json_value_span(after: &str) -> (usize, &str) {
    let trimmed = after.trim_start();
    let lead = after.len() - trimmed.len();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty() {
        return (lead, "");
    }
    if bytes[0] == b'"' {
        let mut i = 1usize;
        while i < bytes.len() {
            if bytes[i] == b'\\' {
                i += 2;
                continue;
            }
            if bytes[i] == b'"' {
                return (lead, &trimmed[..=i]);
            }
            i += 1;
        }
        return (lead, trimmed);
    }
    // Unquoted JSON primitive (number/bool/null): stops at delimiter or whitespace.
    let end = trimmed.find(|c: char| matches!(c, ',' | '}' | ']' | '\r' | '\n') || c.is_whitespace()).unwrap_or(trimmed.len());
    (lead, &trimmed[..end])
}

/// Extract the YAML value slice before any unquoted inline `#` comment.
fn yaml_value_span(after: &str) -> &str {
    let bytes = after.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_double {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_double = false;
            }
        } else if in_single {
            if b == b'\'' {
                in_single = false;
            }
        } else {
            if b == b'"' {
                in_double = true;
            } else if b == b'\'' {
                in_single = true;
            } else if b == b'#' && (i == 0 || bytes[i - 1].is_ascii_whitespace()) {
                return &after[..i];
            }
        }
        i += 1;
    }
    after
}

fn match_value_in_span(text: &str, span_start: usize, span: &str, old_val: &str, new_val: &str) -> Option<(TextEdit, usize)> {
    let mut search = 0usize;
    while let Some(rel) = span[search..].find(old_val) {
        let start = span_start + search + rel;
        let end = start + old_val.len();
        let before_ok = start == 0 || !is_scalar_ident_byte(text.as_bytes()[start - 1]);
        let after_ok = end == text.len() || !is_scalar_ident_byte(text.as_bytes()[end]);
        if before_ok && after_ok {
            return Some((TextEdit { start, end, replacement: new_val.to_string() }, end));
        }
        search += rel + old_val.len().max(1);
    }
    None
}

/// Find the end byte offset of a matching scalar value for `key` starting from
/// `start_offset`, without building an edit (used to advance cursors past
/// untouched units).
pub fn find_scalar_end(text: &str, keys: &[&str], val: &str, start_offset: usize) -> Option<usize> {
    find_scalar(text, keys, val, "", start_offset).map(|(_, end)| end)
}

/// Find a scalar value for `key` (YAML `key: value` / `- key: value`, JSON
/// `"key": "value"`, or escaped embedded JSON `\"key\":\"value\"`) matching
/// `old_val` and build a minimal [`TextEdit`] replacing `old_val` with
/// `new_val`. Searches from `start_offset` so repeated units in one document
/// can be edited in order.
pub fn replace_scalar(text: &str, keys: &[&str], old_val: &str, new_val: &str, start_offset: usize) -> Option<(TextEdit, usize)> {
    if old_val.is_empty() || old_val == new_val {
        return None;
    }
    find_scalar(text, keys, old_val, new_val, start_offset)
}

fn find_scalar(text: &str, keys: &[&str], old_val: &str, new_val: &str, start_offset: usize) -> Option<(TextEdit, usize)> {
    if old_val.is_empty() || start_offset >= text.len() || !text.is_char_boundary(start_offset) {
        return None;
    }
    let slice = &text[start_offset..];
    let mut offset = 0usize;
    for line in slice.split_inclusive('\n') {
        let trimmed = line.trim_start();
        if !trimmed.starts_with('#') {
            // Strip optional YAML list item prefix (`- `) for inline mapping starts.
            let yaml_head = trimmed.strip_prefix("- ").unwrap_or(trimmed);
            let yaml_head_offset = line.len() - yaml_head.len();

            for &key in keys {
                let yaml_pat = format!("{key}:");
                if let Some(rest) = yaml_head.strip_prefix(&yaml_pat) {
                    let base_in_line = yaml_head_offset + yaml_pat.len();
                    let val_part = yaml_value_span(rest);
                    if let Some(found) = match_value_in_span(text, start_offset + offset + base_in_line, val_part, old_val, new_val) {
                        return Some(found);
                    }
                }

                // Scan every JSON `"key":` occurrence on the line (handles compact single-line JSON).
                let json_pat = format!("\"{key}\"");
                let mut scan = 0usize;
                while let Some(rel_pos) = line[scan..].find(&json_pat) {
                    let pos = scan + rel_pos;
                    let after_key = pos + json_pat.len();
                    // Ignore escaped `\"key\"` here; handled by the escaped pass below.
                    let is_escaped = pos > 0 && line.as_bytes()[pos - 1] == b'\\';
                    if !is_escaped {
                        let rest = &line[after_key..];
                        let rest_trim = rest.trim_start();
                        if let Some(after_c) = rest_trim.strip_prefix(':') {
                            let colon_pos = line.len() - rest_trim.len() + 1;
                            let (lead, val_span) = json_value_span(after_c);
                            if let Some(found) = match_value_in_span(text, start_offset + offset + colon_pos + lead, val_span, old_val, new_val) {
                                return Some(found);
                            }
                        }
                    }
                    scan = after_key;
                }

                // Scan escaped JSON inside string literals (e.g. SageMaker PipelineDefinition / serviceRequestPayload).
                let esc_pat = format!("\\\"{key}\\\"");
                let mut esc_scan = 0usize;
                while let Some(rel_pos) = line[esc_scan..].find(&esc_pat) {
                    let pos = esc_scan + rel_pos;
                    let after_key = pos + esc_pat.len();
                    let rest = &line[after_key..];
                    let rest_trim = rest.trim_start();
                    if let Some(after_c) = rest_trim.strip_prefix(':') {
                        let colon_pos = line.len() - rest_trim.len() + 1;
                        let val_trim = after_c.trim_start();
                        let lead = after_c.len() - val_trim.len();
                        let val_span = if let Some(inner) = val_trim.strip_prefix("\\\"") {
                            let end = inner.find("\\\"").map(|i| i + 4).unwrap_or(val_trim.len());
                            &val_trim[..end]
                        } else {
                            let end = val_trim.find(|c: char| matches!(c, ',' | '}' | ']' | '"') || c.is_whitespace()).unwrap_or(val_trim.len());
                            &val_trim[..end]
                        };
                        if let Some(found) = match_value_in_span(text, start_offset + offset + colon_pos + lead, val_span, old_val, new_val) {
                            return Some(found);
                        }
                    }
                    esc_scan = after_key;
                }
            }
        }
        offset += line.len();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use rightsizer_plugin::apply_text_edits;

    #[test]
    fn edits_yaml_preserving_comments() {
        let doc = "# training job\nresources:\n  instance_type: Standard_D16s_v5 # original\n  instance_count: 1\n";
        let (ed, _) = replace_scalar(doc, &["instance_type"], "Standard_D16s_v5", "Standard_D8s_v5", 0).unwrap();
        let out = apply_text_edits(doc, &[ed]).unwrap();
        assert_eq!(out, "# training job\nresources:\n  instance_type: Standard_D8s_v5 # original\n  instance_count: 1\n");
    }

    #[test]
    fn edits_json_without_substring_collision() {
        let doc = "{\n  \"machineType\": \"n2-standard-4\",\n  \"other\": \"n2-standard-48\"\n}\n";
        let (ed, _) = replace_scalar(doc, &["machineType"], "n2-standard-4", "n2-standard-8", 0).unwrap();
        let out = apply_text_edits(doc, &[ed]).unwrap();
        assert_eq!(out, "{\n  \"machineType\": \"n2-standard-8\",\n  \"other\": \"n2-standard-48\"\n}\n");
    }

    #[test]
    fn edits_compact_single_line_json_bounded_and_preserves_hash() {
        let doc = r##"{"cmd":"#!/bin/bash","note":"\"InstanceType\" ignored","InstanceType":"ml.m5.4xlarge","other":"ml.m5.4xlarge"}"##;
        let (ed, _) = replace_scalar(doc, &["InstanceType"], "ml.m5.4xlarge", "ml.m5.2xlarge", 0).unwrap();
        let out = apply_text_edits(doc, &[ed]).unwrap();
        assert_eq!(out, r##"{"cmd":"#!/bin/bash","note":"\"InstanceType\" ignored","InstanceType":"ml.m5.2xlarge","other":"ml.m5.4xlarge"}"##);
    }

    #[test]
    fn respects_plus_dot_dash_boundaries_and_yaml_list_prefix() {
        let doc = "any_of:\n  - cpus: 4+\n  - cpus: 4.5\n  - cpus: 4\n";
        let (ed, _) = replace_scalar(doc, &["cpus"], "4", "8", 0).unwrap();
        let out = apply_text_edits(doc, &[ed]).unwrap();
        assert_eq!(out, "any_of:\n  - cpus: 4+\n  - cpus: 4.5\n  - cpus: 8\n");

        let plus_doc = "resources:\n  - cpus: 8+\n";
        let (ed2, _) = replace_scalar(plus_doc, &["cpus"], "8+", "4+", 0).unwrap();
        let out2 = apply_text_edits(plus_doc, &[ed2]).unwrap();
        assert_eq!(out2, "resources:\n  - cpus: 4+\n");
    }

    #[test]
    fn edits_escaped_json_string_payload() {
        let doc = r#"{"serviceRequestPayload":"{\"ResourceConfig\":{\"InstanceType\":\"ml.m5.4xlarge\"}}"}"#;
        let (ed, _) = replace_scalar(doc, &["InstanceType"], "ml.m5.4xlarge", "ml.m5.2xlarge", 0).unwrap();
        let out = apply_text_edits(doc, &[ed]).unwrap();
        assert_eq!(out, r#"{"serviceRequestPayload":"{\"ResourceConfig\":{\"InstanceType\":\"ml.m5.2xlarge\"}}"}"#);
    }

    #[test]
    fn non_char_boundary_start_offset_does_not_panic() {
        let doc = "name: café\ncpus: 4\n";
        assert!(replace_scalar(doc, &["cpus"], "4", "8", 10).is_none());
    }
}
