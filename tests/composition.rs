// Adapted from Microsoft durabletask-python test_task_composition.py and
// the pure task cases in test_orchestration_executor.py. See licenses/python.txt.
use durabletask::composition::{
    CompositionError, Progress, Semantics, State, Task, TaskCollection,
};

type Tasks = TaskCollection<&'static str, &'static str>;
type Result<T = ()> = std::result::Result<T, CompositionError>;

fn children<'a>(tasks: &'a Tasks, group: &Task) -> &'a [Task] {
    let State::All(children) = tasks.state(group).unwrap() else {
        panic!("expected a successful join")
    };
    children
}

fn values(tasks: &Tasks, group: &Task) -> Vec<&'static str> {
    children(tasks, group)
        .iter()
        .map(|child| match tasks.state(child).unwrap() {
            State::Value(value) => *value,
            other => panic!("expected a leaf value, got {other:?}"),
        })
        .collect()
}

#[test]
fn history_uses_delivery_order_for_pending_and_already_finished_children() -> Result {
    let mut tasks = Tasks::new(Semantics::History);
    let [a, b, c] = std::array::from_fn(|_| tasks.leaf());
    let fan = [a.clone(), b.clone(), c.clone()];
    let race = tasks.when_any(&fan)?;
    let join = tasks.when_all(&fan)?;
    tasks.record(&c, Err("earliest"))?;
    assert_eq!(tasks.state(&race)?, State::Winner(&c));
    assert_eq!(tasks.state(&join)?, State::Pending);
    assert_eq!(tasks.state(&a)?, State::Pending);
    tasks.record(&b, Ok("later"))?;
    tasks.record(&a, Err("last"))?;
    let late_race = tasks.when_any(&fan)?;
    let late_join = tasks.when_all(&fan)?;
    for group in [&race, &late_race] {
        assert_eq!(tasks.state(group)?, State::Winner(&c));
    }
    for group in [&join, &late_join] {
        assert_eq!(tasks.state(group)?, State::Failed(&"earliest"));
    }
    Ok(())
}

#[test]
fn python_precompleted_children_are_observed_in_argument_order() -> Result {
    let mut tasks = Tasks::new(Semantics::Python);
    let [a, b] = std::array::from_fn(|_| tasks.leaf());
    tasks.complete(&b, Err("earlier"))?;
    tasks.complete(&a, Err("argument zero"))?;
    let fan = [a.clone(), b];
    let race = tasks.when_any(&fan)?;
    let join = tasks.when_all(&fan)?;
    assert_eq!(tasks.state(&race)?, State::Winner(&a));
    assert_eq!(tasks.state(&join)?, State::Failed(&"argument zero"));
    Ok(())
}

#[test]
fn repeated_terminal_events_never_replace_a_result_or_advance_a_join() -> Result {
    for mode in [Semantics::History, Semantics::Python] {
        let mut tasks = Tasks::new(mode);
        let [a, b] = std::array::from_fn(|_| tasks.leaf());
        let join = tasks.when_all(&[a.clone(), b.clone(), a.clone()])?;
        assert!(tasks.record(&a, Ok("A"))?);
        assert!(!tasks.record(&a, Ok("changed"))?);
        assert!(!tasks.record(&a, Err("late failure"))?);
        assert_eq!(tasks.progress(&join)?.pending, 1);
        assert_eq!(tasks.state(&join)?, State::Pending);
        tasks.record(&b, Ok("B"))?;
        assert_eq!(values(&tasks, &join), ["A", "B", "A"]);
        let failure = tasks.leaf();
        tasks.record(&failure, Err("original"))?;
        assert!(!tasks.record(&failure, Ok("late"))?);
        assert!(!tasks.record(&failure, Err("other"))?);
        assert_eq!(tasks.state(&failure)?, State::Failed(&"original"));
        let direct = tasks.complete(&failure, Ok("direct"));
        if mode == Semantics::Python {
            assert_eq!(direct, Err(CompositionError::AlreadyCompleted));
        } else {
            assert!(!direct?);
        }
        assert_eq!(tasks.state(&failure)?, State::Failed(&"original"));
    }
    Ok(())
}

#[test]
fn duplicate_positions_survive_precompletion_and_reverse_delivery() -> Result {
    for early in [false, true] {
        let mut tasks = Tasks::new(Semantics::Python);
        let [a, b] = std::array::from_fn(|_| tasks.leaf());
        if early {
            tasks.complete(&a, Ok("A"))?;
        }
        let join = tasks.when_all(&[a.clone(), b.clone(), a.clone()])?;
        assert_eq!(tasks.progress(&join)?.pending, if early { 1 } else { 3 });
        tasks.complete(&b, Ok("B"))?;
        if !early {
            tasks.complete(&a, Ok("A"))?;
        }
        assert_eq!(
            tasks.progress(&join)?,
            Progress {
                completed: 3,
                pending: 0
            }
        );
        assert_eq!(values(&tasks, &join), ["A", "B", "A"]);
    }
    Ok(())
}

#[test]
fn one_terminal_child_satisfies_every_occurrence() -> Result {
    for early in [false, true] {
        let mut tasks = Tasks::new(Semantics::Python);
        let child = tasks.leaf();
        if early {
            tasks.complete(&child, Ok("V"))?;
        }
        let group = tasks.when_all(&[child.clone(), child.clone()])?;
        if !early {
            tasks.complete(&child, Ok("V"))?;
        }
        assert_eq!(values(&tasks, &group), ["V", "V"]);
    }
    Ok(())
}

#[test]
fn shared_pending_children_preserve_both_join_results_in_every_order() -> Result {
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut tasks = Tasks::new(Semantics::Python);
        let fan: [Task; 3] = std::array::from_fn(|_| tasks.leaf());
        let left = tasks.when_all(&fan[..2])?;
        let right = tasks.when_all(&[fan[0].clone(), fan[2].clone()])?;
        let root = tasks.when_all(&[left.clone(), right.clone()])?;
        for i in order {
            tasks.complete(&fan[i], Ok(["A", "B", "C"][i]))?;
        }
        let groups = children(&tasks, &root);
        assert_eq!(values(&tasks, &groups[0]), ["A", "B"]);
        assert_eq!(values(&tasks, &groups[1]), ["A", "C"]);
        assert_eq!(tasks.progress(&left)?.pending, 0);
        assert_eq!(tasks.progress(&right)?.pending, 0);
    }
    Ok(())
}

#[test]
fn shared_duplicate_failure_waits_and_preserves_the_original_error() -> Result {
    let mut tasks = Tasks::new(Semantics::Python);
    let [failed, later, sibling] = std::array::from_fn(|_| tasks.leaf());
    let left = tasks.when_all(&[failed.clone(), later.clone(), failed.clone()])?;
    let right = tasks.when_all(&[failed.clone(), sibling.clone()])?;
    let root = tasks.when_all(&[left.clone(), right.clone()])?;
    tasks.complete(&failed, Err("first failure"))?;
    for group in [&left, &right] {
        assert_eq!(tasks.progress(group)?.pending, 1);
        assert_eq!(tasks.state(group)?, State::Pending);
    }
    assert_eq!(tasks.state(&root)?, State::Pending);
    tasks.complete(&later, Err("later failure"))?;
    assert_eq!(tasks.state(&left)?, State::Failed(&"first failure"));
    assert_eq!(tasks.state(&root)?, State::Pending);
    tasks.complete(&sibling, Ok("ok"))?;
    let (State::Failed(source), State::Failed(result)) =
        (tasks.state(&failed)?, tasks.state(&root)?)
    else {
        panic!("failure missing")
    };
    assert!(std::ptr::eq(source, result));
    Ok(())
}

#[test]
fn overlapping_race_detaches_only_its_own_losers() -> Result {
    for race_first in [false, true] {
        let mut tasks = Tasks::new(Semantics::Python);
        let [shared, sibling, loser] = std::array::from_fn(|_| tasks.leaf());
        let choices = [shared.clone(), loser.clone(), shared.clone()];
        let pair = [shared.clone(), sibling.clone()];
        let (race, group) = if race_first {
            (tasks.when_any(&choices)?, tasks.when_all(&pair)?)
        } else {
            let group = tasks.when_all(&pair)?;
            (tasks.when_any(&choices)?, group)
        };
        let remaining = tasks.when_all(std::slice::from_ref(&loser))?;
        let root = tasks.when_all(&[race.clone(), group.clone()])?;
        tasks.complete(&shared, Ok("A"))?;
        assert_eq!(tasks.state(&race)?, State::Winner(&shared));
        assert_eq!(tasks.dependents(&loser)?, 1);
        assert_eq!(tasks.state(&root)?, State::Pending);
        tasks.complete(&sibling, Ok("B"))?;
        tasks.complete(&loser, Ok("C"))?;
        let result = children(&tasks, &root);
        assert_eq!(tasks.state(&result[0])?, State::Winner(&shared));
        assert_eq!(values(&tasks, &result[1]), ["A", "B"]);
        assert_eq!(values(&tasks, &remaining), ["C"]);
    }
    Ok(())
}

#[test]
fn ready_race_has_no_pending_observers() -> Result {
    for winner in [0, 1] {
        let mut tasks = Tasks::new(Semantics::Python);
        let fan: [Task; 3] = std::array::from_fn(|_| tasks.leaf());
        tasks.complete(&fan[winner], Ok("winner"))?;
        let race = tasks.when_any(&fan)?;
        assert_eq!(tasks.state(&race)?, State::Winner(&fan[winner]));
        for child in &fan {
            assert_eq!(tasks.dependents(child)?, 0);
        }
    }
    Ok(())
}

#[test]
fn nested_races_choose_direct_children_in_the_selected_notification_order() -> Result {
    for mode in [Semantics::Python, Semantics::History] {
        let mut tasks = Tasks::new(mode);
        let [timer, work] = std::array::from_fn(|_| tasks.leaf());
        let first = tasks.when_any(&[timer.clone(), work.clone()])?;
        let second = tasks.when_any(&[first.clone(), timer.clone()])?;
        tasks.record(&timer, Ok("timer"))?;
        let winner = if mode == Semantics::Python {
            &first
        } else {
            &timer
        };
        assert_eq!(tasks.state(&first)?, State::Winner(&timer));
        assert_eq!(tasks.state(&second)?, State::Winner(winner));
        tasks.record(&work, Ok("done"))?;
        assert_eq!(tasks.state(&first)?, State::Winner(&timer));
        assert_eq!(tasks.state(&second)?, State::Winner(winner));
    }
    Ok(())
}

#[test]
fn nested_all_completes_a_race_on_both_success_and_failure() -> Result {
    for failure in [false, true] {
        let mut tasks = Tasks::new(Semantics::Python);
        let [cancel, first, second] = std::array::from_fn(|_| tasks.leaf());
        let all = tasks.when_all(&[first.clone(), second.clone()])?;
        let race = tasks.when_any(&[cancel, all.clone()])?;
        tasks.complete(&first, if failure { Err("boom") } else { Ok("first") })?;
        assert_eq!(tasks.state(&all)?, State::Pending);
        assert_eq!(tasks.state(&race)?, State::Pending);
        tasks.complete(&second, Ok("second"))?;
        assert_eq!(tasks.state(&race)?, State::Winner(&all));
        if failure {
            assert_eq!(tasks.state(&all)?, State::Failed(&"boom"));
        } else {
            assert_eq!(values(&tasks, &all), ["first", "second"]);
        }
    }
    Ok(())
}

#[test]
fn losing_completion_cannot_notify_the_parent_of_a_race_twice() -> Result {
    let mut tasks = Tasks::new(Semantics::Python);
    let [a, b, sibling] = std::array::from_fn(|_| tasks.leaf());
    let race = tasks.when_any(&[a.clone(), b.clone()])?;
    let parent = tasks.when_all(&[race.clone(), sibling.clone()])?;
    for child in [&a, &b] {
        tasks.complete(child, Ok("result"))?;
        assert_eq!(tasks.state(&race)?, State::Winner(&a));
        assert_eq!(tasks.progress(&parent)?.completed, 1);
        assert_eq!(tasks.state(&parent)?, State::Pending);
    }
    tasks.complete(&sibling, Ok("sibling"))?;
    let result = children(&tasks, &parent);
    assert_eq!(tasks.state(&result[0])?, State::Winner(&a));
    assert_eq!(tasks.state(&result[1])?, State::Value(&"sibling"));
    Ok(())
}

#[test]
fn failure_is_private_until_the_last_child_finishes() -> Result {
    let mut tasks = Tasks::new(Semantics::Python);
    let fan: [Task; 3] = std::array::from_fn(|_| tasks.leaf());
    let all = tasks.when_all(&fan)?;
    assert_eq!(tasks.state(&all)?, State::Pending);
    tasks.complete(&fan[0], Err("boom"))?;
    assert_eq!(tasks.state(&all)?, State::Pending);
    tasks.complete(&fan[1], Ok("ok"))?;
    assert_eq!(tasks.state(&all)?, State::Pending);
    tasks.complete(&fan[2], Ok("ok"))?;
    assert_eq!(tasks.state(&all)?, State::Failed(&"boom"));
    Ok(())
}

#[test]
fn precompleted_failure_waits_for_pending_siblings() -> Result {
    let mut tasks = Tasks::new(Semantics::Python);
    let [failed, pending] = std::array::from_fn(|_| tasks.leaf());
    tasks.complete(&failed, Err("boom"))?;
    let all = tasks.when_all(&[failed, pending.clone()])?;
    assert_eq!(tasks.progress(&all)?.completed, 1);
    assert_eq!(tasks.state(&all)?, State::Pending);
    tasks.complete(&pending, Ok("ok"))?;
    assert_eq!(tasks.state(&all)?, State::Failed(&"boom"));
    Ok(())
}

#[test]
fn empty_groups_follow_the_explicit_sdk_rules() -> Result {
    let mut python = Tasks::new(Semantics::Python);
    for group in [python.when_all(&[])?, python.when_any(&[])?] {
        assert_eq!(python.state(&group)?, State::Pending);
    }
    let mut history = Tasks::new(Semantics::History);
    let empty = history.when_all(&[])?;
    assert!(children(&history, &empty).is_empty());
    assert_eq!(history.when_any(&[]), Err(CompositionError::EmptyRace));
    Ok(())
}

#[test]
fn foreign_handles_and_external_group_completions_have_no_effect() -> Result {
    let mut local = Tasks::new(Semantics::History);
    let mut other = Tasks::new(Semantics::History);
    let [ready, pending] = std::array::from_fn(|_| local.leaf());
    let foreign = other.leaf();
    other.record(&foreign, Ok("same"))?;
    local.record(&ready, Ok("same"))?;
    assert_ne!(ready, foreign);
    let mixed = [ready.clone(), pending.clone(), foreign.clone()];
    assert_eq!(local.when_any(&mixed), Err(CompositionError::ForeignTask));
    assert_eq!(local.when_all(&mixed), Err(CompositionError::ForeignTask));
    assert_eq!(
        local.record(&foreign, Ok("bad")),
        Err(CompositionError::ForeignTask)
    );
    assert_eq!(local.dependents(&pending)?, 0);
    let group = local.when_all(&[pending.clone(), ready])?;
    assert_eq!(
        local.record(&group, Ok("bad")),
        Err(CompositionError::NotLeaf)
    );
    assert_eq!(local.state(&group)?, State::Pending);
    local.record(&pending, Ok("same"))?;
    assert_eq!(values(&local, &group), ["same", "same"]);
    assert_eq!(
        local.record(&group, Err("bad")),
        Err(CompositionError::NotLeaf)
    );
    Ok(())
}

#[test]
fn deep_shared_groups_propagate_without_recursive_calls() -> Result {
    let mut tasks = Tasks::new(Semantics::Python);
    let leaf = tasks.leaf();
    let mut root = leaf.clone();
    for _ in 0..4096 {
        root = tasks.when_all(&[root.clone(), root])?;
    }
    tasks.record(&leaf, Err("terminal"))?;
    assert_eq!(tasks.state(&root)?, State::Failed(&"terminal"));
    Ok(())
}
