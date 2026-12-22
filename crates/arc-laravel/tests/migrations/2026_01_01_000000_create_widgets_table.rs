use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("widgets", |table| {
            table.id();
            table.string("name");
        })
        .await
}
