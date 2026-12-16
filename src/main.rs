fn greeting(name: &str) -> String {
    format!("Hello, world! Привет, {name}!")
}

fn main() {
    let name = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "Rust".to_string());
    println!("{}", greeting(&name));
    println!("se-memory: тестовый запуск Rust-проекта");
}

#[cfg(test)]
mod tests {
    use super::greeting;

    #[test]
    fn greets_by_name() {
        assert_eq!(greeting("World"), "Hello, world! Привет, World!");
    }

    #[test]
    fn greets_rust_by_default_name() {
        assert!(greeting("Rust").contains("Привет, Rust!"));
    }
}
