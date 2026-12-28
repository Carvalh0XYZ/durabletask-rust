# Getting started

## Run the sample

Follow the [quick start](../README.md#quick-start). It starts the emulator, one
workflow with a timer, and one activity.
[QUICKSTART.md](../QUICKSTART.md) explains each step, a failure and a separate
consumer project. Its commands are for the fish shell.

## Write a workflow

This workflow waits for one second and then runs an activity. The full program
is [examples/quickstart.rs](../examples/quickstart.rs).

```rust
struct WordCount;

impl Workflow for WordCount {
    const NAME: &'static str = "WordCount";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &["CountWords"];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        ctx.timer(Duration::from_secs(1))?;
        ctx.activity("CountWords", input, Retry { attempts: 1, delay: Duration::ZERO })
    }

    fn activity(&self, _: &str, _: i32, _: &str, input: Value) -> Result<Value> {
        let text = input.as_str().context("expected a string")?;
        Ok(json!(text.split_whitespace().count()))
    }
}
```

The worker runs `run` again on each turn and gives it the recorded results.
Follow these rules in `run`:

- Pass every error on with `?`. The SDK uses it to stop the turn.
- Read the time from the context, not from the computer.
- Do not call a service, read a file or use a random number. Do that in an
  activity.
- Do not change the order of the steps while instances are running. Register a
  new version.

## Run several workflows and entities

Register them in a `task_registry::TaskRegistry`. The worker takes only the
names and versions in the registry. `examples/business/fleet.rs` shows a worker
that reconnects, drains and reports its errors.
