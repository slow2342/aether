use aether_sdk::{Client, Config};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect(Config::new(vec!["127.0.0.1:2379".to_string()])).await?;

    // Put a key-value pair
    client.kv().put(b"hello", b"world").await?;
    println!("put hello=world");

    // Get the key
    let resp = client.kv().get(b"hello").await?;
    for kv in &resp.kvs {
        println!(
            "got {}={}",
            String::from_utf8_lossy(&kv.key),
            String::from_utf8_lossy(&kv.value)
        );
    }

    // Put with lease
    let lease = client.lease().grant(30).await?;
    client
        .kv()
        .put_builder(b"ttl-key", b"ttl-value")
        .lease(lease.id)
        .send()
        .await?;
    println!("put ttl-key with lease {}", lease.id);

    // Range scan
    let resp = client.kv().range(b"hello", b"hello\xff").await?;
    println!("range scan found {} keys", resp.kvs.len());

    // Delete
    let resp = client.kv().delete(b"hello").await?;
    println!("deleted {} keys", resp.deleted);

    // Watch — create then recv to get the watch_id
    let mut watch = client.watch().watch().await?;
    watch
        .create(aether_sdk::pb::WatchCreateRequest {
            key: b"watch-key".to_vec(),
            range_end: Vec::new(),
            prev_kv: false,
            filters: Vec::new(),
        })
        .await?;
    if let Some(resp) = watch.recv().await? {
        println!("watch created, id={}", resp.watch_id);
        watch.cancel(resp.watch_id).await?;
    }

    // Cleanup
    client.lease().revoke(lease.id).await?;

    Ok(())
}
