//! Microsoft durabletask-python examples/custom_data_converter (MIT).
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, FixedOffset, SecondsFormat};
use durabletask::{
    Context, Workflow,
    python_codec::{DataConverter, Decoded},
    python_workflows::LocalHub,
    typed_conversion::TypeCatalog,
    wire::{OrchestrationState, OrchestrationStatus, history_event::EventType},
};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Deserialize, Serialize)]
struct Item {
    name: String,
    quantity: i32,
    unit_price: f64,
}

// Only the wire representations implement Serde. A model needs the application codec.
struct Order {
    customer: String,
    placed_at: DateTime<FixedOffset>,
    items: Vec<Item>,
}

struct Receipt {
    customer: String,
    total: f64,
    item_count: i32,
    confirmation_id: String,
}

trait Model: Sized {
    fn dump(&self) -> Value;
    fn validate(value: Value) -> Result<Self>;
}

impl Model for Order {
    fn dump(&self) -> Value {
        let precision = if self.placed_at.timestamp_subsec_micros() == 0 {
            SecondsFormat::Secs
        } else {
            SecondsFormat::Micros
        };
        json!({
            "customer":self.customer,
            "placed_at":self.placed_at.to_rfc3339_opts(precision,true),
            "items":self.items,
        })
    }

    fn validate(value: Value) -> Result<Self> {
        let customer: String = serde_json::from_value(value["customer"].clone())?;
        let placed_at = DateTime::parse_from_rfc3339(
            value["placed_at"].as_str().context("missing placed_at")?,
        )?;
        let items: Vec<Item> = serde_json::from_value(value["items"].clone())?;
        ensure!(
            !customer.is_empty() && !items.is_empty(),
            "validation requires a customer and items"
        );
        for item in &items {
            ensure!(!item.name.is_empty(), "validation requires item name");
            ensure!(item.quantity > 0, "quantity validation failed");
            ensure!(item.unit_price >= 0.0, "negative unit price");
        }
        Ok(Self {
            customer,
            placed_at,
            items,
        })
    }
}

impl Model for Receipt {
    fn dump(&self) -> Value {
        json!({"customer":self.customer,"total":self.total,"item_count":self.item_count,"confirmation_id":self.confirmation_id})
    }

    fn validate(value: Value) -> Result<Self> {
        Ok(Self {
            customer: serde_json::from_value(value["customer"].clone())?,
            total: serde_json::from_value(value["total"].clone())?,
            item_count: serde_json::from_value(value["item_count"].clone())?,
            confirmation_id: serde_json::from_value(value["confirmation_id"].clone())?,
        })
    }
}

struct Models;

impl<T: Model> DataConverter<T> for Models {
    fn serialize(&self, value: Option<&T>) -> Result<Option<String>> {
        value
            .map(|model| serde_json::to_string(&model.dump()))
            .transpose()
            .map_err(Into::into)
    }

    fn deserialize(&self, data: Option<&str>) -> Result<Decoded<T>> {
        match data {
            None | Some("") => Ok(Decoded::Absent),
            Some(text) => self.coerce(serde_json::from_str(text)?),
        }
    }

    fn coerce(&self, value: Value) -> Result<Decoded<T>> {
        if value.is_null() {
            return Ok(Decoded::Absent);
        }
        Ok(Decoded::Typed(T::validate(value)?))
    }
}

fn catalog() -> Result<TypeCatalog> {
    let mut types = TypeCatalog::default();
    types.bind::<Order>(Models)?;
    types.bind::<Receipt>(Models)?;
    types.register::<f64>("float")?;
    types.register::<String>("str")?;
    Ok(types)
}

fn sample() -> Result<Order> {
    Ok(Order {
        customer: "Contoso".into(),
        placed_at: DateTime::parse_from_rfc3339("2025-01-02T03:04:05.678901Z")?,
        items: vec![
            Item {
                name: "Widget".into(),
                quantity: 3,
                unit_price: 25.0,
            },
            Item {
                name: "Gadget".into(),
                quantity: 1,
                unit_price: 99.99,
            },
        ],
    })
}

#[test]
fn opaque_order_requires_explicit_converter_on_each_side() -> Result<()> {
    let order = sample()?;
    let mut types = TypeCatalog::default();
    assert!(
        types
            .encode(&order)
            .unwrap_err()
            .to_string()
            .contains("Order")
    );
    types.bind::<Order>(Models)?;
    assert!(types.bind::<Order>(Models).is_err());
    let wire = types.encode(&order)?;
    let unconfigured = TypeCatalog::default();
    assert!(unconfigured.codec::<Order>().is_err());
    assert!(
        types
            .codec::<Order>()?
            .deserialize(Some(&wire))?
            .into_typed()?
            .is_some()
    );
    Ok(())
}

#[test]
fn nested_order_and_iso_time_round_trip_through_the_bound_model_codec() -> Result<()> {
    let types = catalog()?;
    let order = sample()?;
    let wire = types.encode(&order)?;
    let payload: Value = serde_json::from_str(&wire)?;
    assert_eq!(payload["customer"], "Contoso");
    assert_eq!(payload["placed_at"], "2025-01-02T03:04:05.678901Z");
    assert_eq!(payload["items"][0]["name"], "Widget");
    let restored = types
        .codec::<Order>()?
        .deserialize(Some(&wire))?
        .into_typed()?
        .unwrap();
    assert_eq!(restored.items[0].quantity, 3);
    assert_eq!(restored.placed_at, order.placed_at);
    let mut malformed = payload;
    malformed["items"][0]["name"] = json!("");
    assert!(types.codec::<Order>()?.coerce(malformed).is_err());
    Ok(())
}

struct Process(Arc<TypeCatalog>);
impl Workflow for Process {
    const NAME: &'static str = "process_order";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["calculate_total", "charge_payment"];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let order = self
            .0
            .codec::<Order>()?
            .coerce(input)?
            .into_typed()?
            .context("missing order")?;
        let total: f64 = self.0.call(ctx, "calculate_total", &order)?;
        let confirmation_id: String = self.0.call(ctx, "charge_payment", &total)?;
        let receipt = Receipt {
            customer: order.customer,
            total,
            item_count: order.items.iter().map(|item| item.quantity).sum(),
            confirmation_id,
        };
        Ok(serde_json::from_str(&self.0.encode(&receipt)?)?)
    }

    fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
        match name {
            "calculate_total" => {
                let order = self
                    .0
                    .codec::<Order>()?
                    .coerce(input)?
                    .into_typed()?
                    .context("missing activity order")?;
                let total: f64 = order
                    .items
                    .iter()
                    .map(|item| f64::from(item.quantity) * item.unit_price)
                    .sum();
                Ok(json!((total * 100.0).round_ties_even() / 100.0))
            }
            "charge_payment" => {
                let amount = self
                    .0
                    .codec::<f64>()?
                    .coerce(input)?
                    .into_typed()?
                    .context("missing payment")?;
                ensure!(amount > 0.0, "payment amount must be positive");
                Ok(json!(format!("PAY-{}", (amount * 100.0) as i64)))
            }
            _ => bail!("unknown activity"),
        }
    }
}

fn run(types: &Arc<TypeCatalog>, order: &Order) -> Result<(OrchestrationState, Vec<String>)> {
    let mut hub = LocalHub::new(Default::default(), 32)?;
    hub.register(Process(Arc::clone(types)))?;
    let input = serde_json::from_str(&types.encode(order)?)?;
    hub.start(Process::NAME, "order", input)?;
    let state = hub.state("order").context("missing order state")?;
    let scheduled = hub
        .history("order")
        .unwrap()
        .iter()
        .filter_map(|event| match &event.event_type {
            Some(EventType::TaskScheduled(task)) => Some(task.name.clone()),
            _ => None,
        })
        .collect();
    Ok((
        OrchestrationState::decode(state.encode_to_vec().as_slice())?,
        scheduled,
    ))
}

#[test]
fn client_reconstructs_receipt_after_total_and_payment_replay() -> Result<()> {
    let types = Arc::new(catalog()?);
    let (state, scheduled) = run(&types, &sample()?)?;
    assert_eq!(
        state.orchestration_status,
        i32::from(OrchestrationStatus::Completed),
        "{:?}",
        state.failure_details
    );
    assert_eq!(scheduled, ["calculate_total", "charge_payment"]);
    let receipt = types
        .codec::<Receipt>()?
        .deserialize(state.output.as_deref())?
        .into_typed()?
        .unwrap();
    assert_eq!(receipt.customer, "Contoso");
    assert_eq!(receipt.item_count, 4);
    assert!((receipt.total - 174.99).abs() < 1e-8);
    assert_eq!(receipt.confirmation_id, "PAY-17499");
    Ok(())
}

#[test]
fn unchecked_negative_quantity_fails_inside_orchestration_before_payment() -> Result<()> {
    let types = Arc::new(catalog()?);
    let mut order = sample()?;
    order.items.truncate(1);
    order.items[0].quantity = -1;
    let (state, scheduled) = run(&types, &order)?;
    assert_eq!(
        state.orchestration_status,
        i32::from(OrchestrationStatus::Failed)
    );
    assert!(scheduled.is_empty());
    assert!(
        state
            .failure_details
            .unwrap()
            .error_message
            .to_lowercase()
            .contains("quantity")
    );
    Ok(())
}

#[cfg(feature = "python-oracle")]
#[test]
fn pinned_pydantic_wire_is_interoperable_with_local_worker_and_client() -> Result<()> {
    #[derive(Deserialize)]
    struct Examples {
        order: String,
        invalid: String,
        receipt: String,
    }
    let examples: Examples =
        serde_json::from_slice(&std::fs::read("target/parity/typed-orders.json")?)?;
    let types = Arc::new(catalog()?);
    let codec = types.codec::<Order>()?;
    let order = codec
        .deserialize(Some(&examples.order))?
        .into_typed()?
        .unwrap();
    assert_eq!(order.items[0].quantity, 3);
    assert!(TypeCatalog::default().encode(&order).is_err());
    assert_eq!(
        serde_json::from_str::<Value>(&types.encode(&order)?)?,
        serde_json::from_str::<Value>(&examples.order)?
    );
    let (state, _) = run(&types, &order)?;
    assert_eq!(
        state.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    let receipt = types
        .codec::<Receipt>()?
        .deserialize(state.output.as_deref())?
        .into_typed()?
        .unwrap();
    assert_eq!(
        receipt.dump(),
        serde_json::from_str::<Value>(&examples.receipt)?
    );
    assert!(codec.deserialize(Some(&examples.invalid)).is_err());
    let mut hub = LocalHub::new(Default::default(), 32)?;
    hub.register(Process(types))?;
    hub.start(
        Process::NAME,
        "invalid",
        serde_json::from_str(&examples.invalid)?,
    )?;
    let state = hub.state("invalid").unwrap();
    assert_eq!(
        state.orchestration_status,
        i32::from(OrchestrationStatus::Failed)
    );
    assert!(
        state
            .failure_details
            .as_ref()
            .unwrap()
            .error_message
            .contains("quantity")
    );
    Ok(())
}
