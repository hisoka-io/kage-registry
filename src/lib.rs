pub fn hello() -> &'static str {
    "hello world"
}

#[cfg(test)]
mod tests {
    #[test]
    fn says_hello() {
        assert_eq!(super::hello(), "hello world");
    }
}
