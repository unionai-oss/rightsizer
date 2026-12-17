//! Minimal byte-range text edits for YAML/JSON machine-type fields
//! (preserving surrounding comments and formatting; plugins.md §2).

use rightsizer_plugin::TextEdit;

/// Find a scalar value for `key` (YAML `key: value` or JSON `"key": "value"`)
/// matching `old_val` and build a minimal [`TextEdit`] replacing `old_val` with
/// `new_val`. Searches from `start_offset` so repeated units in one document
/// can be edited in order.
pub fn replace_scalar(
    text: &str,
    keys: &[&str],
    old_val: &str,
    new_val: &str,
    start_offset: usize,
) -> Option<(TextEdit, usize)> {
    if old_val == new_val || start_offset >= text.len() {
        return None;
    }
    let slice = &text[start_offset..];
    let mut offset = 0usize;
    for line in slice.split_inclusive('\n') {
        let trimmed = line.trim_start();
        if !trimmed.starts_with('#') {
            for &key in keys {
                // Match YAML `key:` or JSON `"key":`
                let yaml_pat = format!("{key}:");
                let json_pat = format!("\"{key}\"");
                let after_colon = if let Some(rest) = trimmed.strip_prefix(&yaml_pat) {
                    Some((line.len() - trimmed.len() + yaml_pat.len(), rest))
                } else if let Some(rest) = trimmed.strip_prefix(&json_pat) {
                    let rest_trim = rest.trim_start();
                    if let Some(after_c) = rest_trim.strip_prefix(':') {
                        let colon_pos = line.len() - rest_trim.len() + 1;
                        Some((colon_pos, after_c))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some((base_in_line, after)) = after_colon {
                    // Locate `old_val` within the value part (before any inline `#` comment).
                    let val_part = after.split('#').next().unwrap_or(after);
                    if let Some(rel) = val_part.find(old_val) {
                        let start = start_offset + offset + base_in_line + rel;
                        let end = start + old_val.len();
                        // Verify word/quote boundaries so `n2-standard-4` does not match `n2-standard-48`.
                        let before_ok = start == 0
                            || !text.as_bytes()[start - 1].is_ascii_alphanumeric();
                        let after_ok = end == text.len()
                            || !text.as_bytes()[end].is_ascii_alphanumeric();
                        if before_ok && after_ok {
                            return Some((
                                TextEdit {
                                    start,
                                    end,
                                    replacement: new_val.to_string(),
                                },
                                start_offset + offset + line.len(),
                            ));
                        }
                    }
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
}
