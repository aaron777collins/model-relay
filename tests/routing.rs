use relay::protocol::{parse_context_size, parse_route_tokens, RouteOptions, MAX_CONTEXT};

fn tokens(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| item.to_string()).collect()
}

#[test]
fn context_sizes_use_binary_units() {
    assert_eq!(parse_context_size("256k"), Some(256 * 1024));
    assert_eq!(parse_context_size("256K"), Some(256 * 1024));
    assert_eq!(parse_context_size("1m"), Some(1024 * 1024));
    assert_eq!(parse_context_size(" 1M "), Some(1024 * 1024));
    assert_eq!(parse_context_size("131072"), Some(131072));
    assert_eq!(parse_context_size(&MAX_CONTEXT.to_string()), Some(MAX_CONTEXT));
}

#[test]
fn context_sizes_reject_garbage() {
    assert_eq!(parse_context_size(""), None);
    assert_eq!(parse_context_size("k"), None);
    assert_eq!(parse_context_size("0"), None);
    assert_eq!(parse_context_size("256kb"), None);
    assert_eq!(parse_context_size("abc"), None);
    assert_eq!(parse_context_size(&(MAX_CONTEXT + 1).to_string()), None);
    assert_eq!(parse_context_size(&format!("{}k", MAX_CONTEXT / 1024 + 1)), None);
}

#[test]
fn route_tokens_control_speed_and_floor() {
    assert_eq!(parse_route_tokens(&tokens(&[])).unwrap(), RouteOptions::default());
    assert!(!parse_route_tokens(&tokens(&["fast"])).unwrap().slowest);
    assert!(parse_route_tokens(&tokens(&["slow"])).unwrap().slowest);
    assert!(parse_route_tokens(&tokens(&["SLOW"])).unwrap().slowest);
    let options = parse_route_tokens(&tokens(&["fast", "256k"])).unwrap();
    assert!(!options.slowest);
    assert_eq!(options.min_context, 256 * 1024);
    let options = parse_route_tokens(&tokens(&["1m", "slow"])).unwrap();
    assert!(options.slowest);
    assert_eq!(options.min_context, 1024 * 1024);
    assert!(parse_route_tokens(&tokens(&["a", "b", "c"])).is_none());
    assert!(parse_route_tokens(&tokens(&["256kb"])).is_none());
}
