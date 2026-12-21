use laravel::model::model;
use laravel::time::Timestamp;

/// CRUD side: a plain Laravel model written next to the Arc `Account` stream.
#[model]
pub struct Customer {
    pub id: u64,
    pub account_id: String,
    pub name: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
