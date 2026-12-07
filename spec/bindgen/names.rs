//! Names of WIT, which are in kebab case, in Rust.

pub fn pascal(name: &str) -> String {
    let word = |word: &str| word[..1].to_uppercase() + &word[1..];
    name.split('-').map(word).collect()
}

pub fn snake(name: &str) -> String {
    name.replace('-', "_")
}
