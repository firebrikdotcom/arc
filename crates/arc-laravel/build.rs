fn main() {
    // `laravel::db::migrations!` reads this directory at compile time.
    println!("cargo::rerun-if-changed=database/migrations");
}
