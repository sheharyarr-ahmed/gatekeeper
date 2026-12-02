//! Rebuilds the crate when a migration is added. `sqlx::migrate!` embeds the
//! `migrations/` folder, but the compiler watches only the files that were
//! there at the last build; on stable Rust only a build script can make Cargo
//! watch the folder (sqlx 0.9.1, the `migrate!` docs).

fn main() {
    println!("cargo:rerun-if-changed=migrations");
}
