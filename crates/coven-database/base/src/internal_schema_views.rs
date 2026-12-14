//! Which of coven's objects app SQL may read. Their SQL is in coven-schema.

/// Whether `name` is one of coven's views or tables app SQL may read.
pub fn app_readable(name: &str) -> bool {
    coven_schema::READABLE.iter().any(|object| object.eq_ignore_ascii_case(name))
}
