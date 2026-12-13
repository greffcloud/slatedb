use slatedb::object_store::memory::InMemory;
use slatedb::{Db, Error};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let object_store = Arc::new(InMemory::new());
    let db = Db::open("/tmp/slatedb_simple_example", object_store).await?;

    let main = db.main();
    let write = main
        .put(b"key", slatedb::bytes::Bytes::from_static(b"value"))
        .await?;
    write.await_durable().await?;

    match main.get(b"key").await? {
        Some(value) => println!("value: {value:?}"),
        None => println!("value not found"),
    }

    db.close().await?;

    Ok(())
}
