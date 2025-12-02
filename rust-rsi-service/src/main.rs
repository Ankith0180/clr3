use std::collections::HashMap;
use std::time::Duration;
use rdkafka::message::Message;

use anyhow::Result;
use futures::StreamExt;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::BorrowedMessage;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::ClientConfig;
use serde::{Deserialize, Serialize};
use serde_json::Value;

const PERIOD: usize = 14;

#[derive(Debug, Deserialize)]
struct Trade {
    token_address: String,
    price_in_sol: f64,
    block_time: String,
    // you can add more fields if needed
}

#[derive(Debug, Serialize)]
struct RsiEvent {
    token_address: String,
    rsi: f64,
    block_time: String,
    price_in_sol: f64,
}

fn compute_rsi(prices: &[f64]) -> Option<f64> {
    if prices.len() < PERIOD + 1 {
        return None;
    }

    let mut gains = 0.0;
    let mut losses = 0.0;

    for i in 1..=PERIOD {
        let diff = prices[prices.len() - PERIOD - 1 + i] - prices[prices.len() - PERIOD - 1 + i - 1];
        if diff > 0.0 {
            gains += diff;
        } else {
            losses -= diff; // diff is negative
        }
    }

    if losses == 0.0 {
        return Some(100.0);
    }

    let avg_gain = gains / PERIOD as f64;
    let avg_loss = losses / PERIOD as f64;
    let rs = avg_gain / avg_loss;
    let rsi = 100.0 - (100.0 / (1.0 + rs));
    Some(rsi)
}

fn parse_trade(msg: &BorrowedMessage) -> Option<Trade> {
    let payload = msg.payload()?;
    let v: Value = serde_json::from_slice(payload).ok()?;

    Some(Trade {
        token_address: v.get("token_address")?.as_str()?.to_string(),
        price_in_sol: v.get("price_in_sol")?.as_f64()?,
        block_time: v
            .get("block_time")
            .and_then(|b| b.as_str())
            .unwrap_or_default()
            .to_string(),
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let broker = std::env::var("KAFKA_BROKER").unwrap_or_else(|_| "localhost:9092".into());
    let in_topic = std::env::var("TRADE_TOPIC").unwrap_or_else(|_| "trade-data".into());
    let out_topic = std::env::var("RSI_TOPIC").unwrap_or_else(|_| "rsi-data".into());

    println!("Using broker: {broker}");
    println!("Consuming from: {in_topic}, producing to: {out_topic}");

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &broker)
        .set("group.id", "rust-rsi-consumer")
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("enable.auto.commit", "true")
        .create()?;

    consumer.subscribe(&[&in_topic])?;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &broker)
        .create()?;

    let mut price_history: HashMap<String, Vec<f64>> = HashMap::new();

    let mut stream = consumer.stream();

    println!("Starting consumer loop...");

    while let Some(result) = stream.next().await {
        match result {
            Err(e) => {
                eprintln!("Kafka error: {e:?}");
            }
            Ok(msg) => {
                if let Some(trade) = parse_trade(&msg) {
                    let prices = price_history.entry(trade.token_address.clone()).or_default();
                    prices.push(trade.price_in_sol);

                    // keep memory small
                    if prices.len() > PERIOD + 50 {
                        let drop = prices.len() - (PERIOD + 50);
                        prices.drain(0..drop);
                    }

                    if let Some(rsi) = compute_rsi(prices) {
                        let event = RsiEvent {
                            token_address: trade.token_address.clone(),
                            rsi,
                            block_time: trade.block_time.clone(),
                            price_in_sol: trade.price_in_sol,
                        };

                        let payload = serde_json::to_string(&event)?;
                        let key = trade.token_address.clone();

                        let record = FutureRecord::to(&out_topic)
                            .key(&key)
                            .payload(&payload);

                        let _ = producer
                            .send(record, Duration::from_secs(0))
                            .await
                            .map_err(|(e, _)| e);

                        println!(
                            "RSI published: token={} price={} rsi={}",
                            event.token_address, event.price_in_sol, event.rsi
                        );
                    }
                }
            }
        }
    }

    Ok(())
}
