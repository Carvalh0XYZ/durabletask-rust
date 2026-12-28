use durabletask::{
    channels::{Case, Channels, SelectError, Selected},
    composition::{CompositionError, Semantics, State, TaskCollection},
};
use std::rc::Rc;

type Engine = Channels<i32, (), &'static str>;

#[test]
fn drain_releases_values_in_place() {
    let mut engine = Channels::<Rc<usize>, (), ()>::new();
    let root = engine.scope();
    let queue = engine.channel(256);
    for i in 0..256 {
        assert_eq!(
            engine.select(&root, &root, &[Case::Send(&queue, Rc::new(i))]),
            Ok(Some((0, Selected::Sent)))
        );
    }
    let addresses: Vec<_> = engine
        .buffered(&queue)
        .unwrap()
        .map(std::ptr::from_ref)
        .collect();
    for (i, address) in addresses.into_iter().enumerate() {
        let head = engine.buffered(&queue).unwrap().next().unwrap();
        assert_eq!(std::ptr::from_ref(head), address);
        let weak = Rc::downgrade(head);
        let Some((0, Selected::Received(value))) = engine
            .select(&root, &root, &[Case::Receive(&queue)])
            .unwrap()
        else {
            panic!("missing value {i}");
        };
        assert_eq!(*value, i);
        drop(value);
        assert!(weak.upgrade().is_none());
    }
    assert_eq!(engine.buffered(&queue).unwrap().count(), 0);
}

#[test]
fn earlier_task_prevents_both_buffer_effects() {
    let mut engine = Engine::new();
    let root = engine.scope();
    let task = engine.leaf();
    engine.record(&task, Ok(())).unwrap();
    let queue = engine.channel(1);
    engine
        .select(&root, &root, &[Case::Send(&queue, 7)])
        .unwrap();
    assert_eq!(
        engine.select(&root, &root, &[Case::Receive(&queue), Case::Task(&task)]),
        Ok(Some((1, Selected::Task)))
    );
    assert_eq!(
        engine.select(&root, &root, &[Case::Receive(&queue)]),
        Ok(Some((0, Selected::Received(7))))
    );
    assert_eq!(
        engine.select(&root, &root, &[Case::Send(&queue, 99), Case::Task(&task)]),
        Ok(Some((1, Selected::Task)))
    );
    assert_eq!(engine.buffered(&queue).unwrap().count(), 0);
}

#[test]
fn canceled_child_preserves_buffer() {
    let mut engine = Engine::new();
    let root = engine.scope();
    let mut child = engine.scope();
    let queue = engine.channel(1);
    engine
        .select(&root, &root, &[Case::Send(&queue, 1)])
        .unwrap();
    child.cancel();
    for case in [Case::Send(&queue, 2), Case::Receive(&queue)] {
        assert_eq!(
            engine.select(&child, &child, &[case]),
            Err(SelectError::Canceled)
        );
    }
    assert_eq!(
        engine.select(&root, &root, &[Case::Receive(&queue)]),
        Ok(Some((0, Selected::Received(1))))
    );
}

#[test]
fn foreign_channel_rejected_before_send() {
    let mut local = Engine::new();
    let root = local.scope();
    let mut other = Engine::new();
    let queue = other.channel(1);
    assert_eq!(
        local.select(
            &root,
            &root,
            &[Case::Send(&queue, 1), Case::Receive(&queue)]
        ),
        Err(SelectError::Foreign)
    );
    assert_eq!(other.buffered(&queue).unwrap().count(), 0);
}

#[test]
fn foreign_cases_even_after_local_winner() {
    for ready in [false, true] {
        for local_ready in [false, true] {
            let mut local = Engine::new();
            let root = local.scope();
            let task = local.leaf();
            let mut other = Engine::new();
            let owner = other.scope();
            let foreign = other.leaf();
            let event = other.event();
            if ready {
                other.record(&foreign, Ok(())).unwrap();
                other.raise(&event, "42".into()).unwrap();
            }
            if local_ready {
                local.record(&task, Ok(())).unwrap();
            }
            for case in [Case::Task(&foreign), Case::Event(&event)] {
                assert_eq!(
                    local.select(&root, &root, &[Case::Task(&task), case]),
                    Err(SelectError::Foreign)
                );
            }
            assert_eq!(
                other
                    .select(&owner, &owner, &[Case::Event(&event)])
                    .unwrap(),
                ready.then(|| (0, Selected::Event("42".into())))
            );
            assert_eq!(local.tasks().dependents(&task), Ok(0));
            assert_eq!(other.tasks().dependents(&foreign), Ok(0));
        }
    }
}

#[test]
fn foreign_race_registers_no_dependents() {
    for ready in [false, true] {
        for local_ready in [false, true] {
            let mut local = TaskCollection::<(), ()>::new(Semantics::History);
            let mut other = TaskCollection::<(), ()>::new(Semantics::History);
            let task = local.leaf();
            let foreign = other.leaf();
            if ready {
                other.record(&foreign, Ok(())).unwrap();
            }
            if local_ready {
                local.record(&task, Ok(())).unwrap();
            }
            assert_eq!(
                local.when_any(&[task.clone(), foreign.clone()]),
                Err(CompositionError::ForeignTask)
            );
            assert_eq!(local.dependents(&task), Ok(0));
            assert_eq!(other.dependents(&foreign), Ok(0));
        }
    }
}

#[test]
fn either_canceled_scope_precedes_event_access() {
    for payload in [None, Some("42"), Some(r#""not an integer""#)] {
        let mut engine = Engine::new();
        let root = engine.scope();
        let mut child = engine.scope();
        let event = engine.event();
        if let Some(raw) = payload {
            engine.raise(&event, raw.into()).unwrap();
        }
        child.cancel();
        for (current, supplied) in [(&child, &root), (&root, &child), (&child, &child)] {
            assert_eq!(
                engine.select(current, supplied, &[Case::Event(&event)]),
                Err(SelectError::Canceled)
            );
        }
        let receive = [Case::Event(&event)];
        assert_eq!(
            engine.select(&root, &root, &receive).unwrap(),
            payload.map(|raw| (0, Selected::Event(raw.into())))
        );
        assert_eq!(engine.select(&root, &root, &receive), Ok(None));
    }
}

#[test]
fn mixed_order_and_duplicate_cases() {
    let mut engine = Engine::new();
    let root = engine.scope();
    let child = engine.scope();
    let a = engine.channel(2);
    let b = engine.channel(1);
    let event = engine.event();
    let task = engine.leaf();
    let mut select = |case| engine.select(&root, &child, &[case]).unwrap();
    assert_eq!(select(Case::Receive(&a)), None);
    assert_eq!(select(Case::Send(&b, 2)), Some((0, Selected::Sent)));
    assert_eq!(select(Case::Send(&b, 3)), None);
    assert_eq!(select(Case::Send(&a, 4)), Some((0, Selected::Sent)));
    engine.raise(&event, "5".into()).unwrap();
    assert!(engine.record(&task, Err("failed")).unwrap());
    assert!(!engine.record(&task, Ok(())).unwrap());
    let cases = [
        Case::Send(&a, 6),
        Case::Task(&task),
        Case::Event(&event),
        Case::Receive(&a),
        Case::Receive(&b),
        Case::Receive(&b),
    ];
    for winner in [
        (4, Selected::Received(2)),
        (3, Selected::Received(4)),
        (2, Selected::Event("5".into())),
        (1, Selected::Task),
    ] {
        assert_eq!(engine.select(&child, &root, &cases), Ok(Some(winner)));
    }
    assert!(matches!(engine.tasks().state(&task), Ok(State::Failed(_))));
    assert_eq!(engine.buffered(&a).unwrap().count(), 0);
}
