//! The request's input as PHP's `$request->input()` reads it: the query string, with the body
//! input on top. Laravel Rust's `Request::parse` reads the body alone.

use laravel::http::Request;
use serde_json::{Map, Value};

/// The deepest bracket nesting a query parameter may have, as in Laravel Rust's form parsing.
const MAX_NESTING: usize = 64;

/// The query string's parameters, with the body's input (when it was read) replacing those of
/// the same name: PHP's `$request->input()`.
///
/// # Errors
///
/// Fails like [`Request::parse`] when the body's input can't be read.
pub(crate) fn input(request: &Request) -> laravel::Result<Map<String, Value>> {
    let mut input = query(request);
    for (key, value) in request.parse::<Map<String, Value>>()? {
        input.insert(key, value);
    }
    Ok(input)
}

/// The query string's parameters with PHP's bracket syntax: `a[b]=1&c[]=2` becomes
/// `{"a": {"b": "1"}, "c": ["2"]}`. A later parameter replaces an earlier one of the same name.
pub(crate) fn query(request: &Request) -> Map<String, Value> {
    request.uri().query().map(parse_query).unwrap_or_default()
}

pub(crate) fn parse_query(query: &str) -> Map<String, Value> {
    let mut input = Value::Object(Map::new());

    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        let Some(segments) = key_segments(&key) else { continue };
        let mut segments = segments.into_iter();
        let Some(first) = segments.next().filter(|first| !first.is_empty()) else {
            continue;
        };
        insert(&mut input, first, segments, value.into_owned());
    }

    match input {
        Value::Object(map) => map,
        _ => Map::new(),
    }
}

/// `a[b][]` as `["a", "b", ""]`, or `None` when the key nests too deeply.
fn key_segments(key: &str) -> Option<Vec<String>> {
    let Some(bracket) = key.find('[') else {
        return Some(vec![key.to_owned()]);
    };

    let mut segments = vec![key[..bracket].to_owned()];
    let mut rest = &key[bracket..];

    while let Some(stripped) = rest.strip_prefix('[') {
        let Some(end) = stripped.find(']') else { break };
        if segments.len() > MAX_NESTING {
            return None;
        }
        segments.push(stripped[..end].to_owned());
        rest = &stripped[end + 1..];
    }

    Some(segments)
}

fn insert(target: &mut Value, segment: String, mut rest: impl Iterator<Item = String>, value: String) {
    let next = rest.next();

    if segment.is_empty() {
        if !target.is_array() {
            *target = Value::Array(Vec::new());
        }
        let Value::Array(items) = target else { return };

        match next {
            None => items.push(Value::String(value)),
            Some(next) => {
                let mut item = Value::Object(Map::new());
                insert(&mut item, next, rest, value);
                items.push(item);
            }
        }
        return;
    }

    if !target.is_object() {
        *target = Value::Object(Map::new());
    }
    let Value::Object(map) = target else { return };

    match next {
        None => {
            map.insert(segment, Value::String(value));
        }
        Some(next) => {
            let child = map.entry(segment).or_insert(Value::Null);
            insert(child, next, rest, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::parse_query;

    #[test]
    fn query_strings_nest_like_php() {
        let input = parse_query("a[b]=john%20doe&a[c][]=1&a[c][]=2&d=x&d=y&e&=z");

        assert_eq!(
            serde_json::Value::Object(input),
            json!({ "a": { "b": "john doe", "c": ["1", "2"] }, "d": "y", "e": "" })
        );
    }
}
