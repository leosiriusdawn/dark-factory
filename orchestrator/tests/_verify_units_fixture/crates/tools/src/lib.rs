pub fn twice(value: u64) -> u64 {
    fixture_core::add(value, value)
}

#[cfg(test)]
mod tests {
    #[test]
    fn doubles() {
        assert_eq!(super::twice(3), 6);
    }
}
