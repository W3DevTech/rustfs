// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Drive search-query (`q`) construction. Values are untrusted object names and keys.

/// Quote a string literal for a `q` expression.
pub(crate) fn literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for c in value.chars() {
        if c == '\\' || c == '\'' {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('\'');
    out
}

pub(crate) fn in_parent(parent: &str) -> String {
    format!("{} in parents", literal(parent))
}

pub(crate) fn name_equals(name: &str) -> String {
    format!("name = {}", literal(name))
}

pub(crate) fn app_property_equals(key: &str, value: &str) -> String {
    format!("appProperties has {{ key={} and value={} }}", literal(key), literal(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_escapes_quote_and_backslash() {
        assert_eq!(literal("plain"), "'plain'");
        assert_eq!(literal("it's"), r"'it\'s'");
        assert_eq!(literal(r"a\b"), r"'a\\b'");
    }

    #[test]
    fn injection_attempt_stays_inside_literal() {
        let q = name_equals("x' or trashed = true or name = '");
        assert_eq!(q, r"name = 'x\' or trashed = true or name = \''");
    }

    #[test]
    fn property_expression_shape() {
        assert_eq!(app_property_equals("rfs_v", "v1"), "appProperties has { key='rfs_v' and value='v1' }");
    }
}
