use super::Tested;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Instant;

pub type Id = u32;

#[derive(Debug, Clone)]
pub struct Done {
    pub id: Id,
    pub began: Instant,
    pub ended: Option<Instant>,
    pub saw: BTreeMap<String, Vec<Id>>,
    pub added_to: BTreeSet<String>,
}

fn may_still_be_under_way(done: &Done, key: &str, shared: &[&str]) -> bool {
    let is_shared = |key: &str| shared.contains(&key);
    is_shared(key) && !done.added_to.is_empty() && !done.added_to.iter().any(|key| is_shared(key))
}

fn orders(lists: &BTreeMap<String, Vec<Id>>) -> Tested<HashMap<(&str, Id), usize>> {
    let mut places = HashMap::new();
    for (key, list) in lists {
        for (at, id) in list.iter().enumerate() {
            if places.insert((key.as_str(), *id), at).is_some() {
                return Err(format!("{id} is in {key} twice").into());
            }
        }
    }
    Ok(places)
}

fn find_cycle(after: &[Vec<usize>]) -> Option<Vec<usize>> {
    let mut waiting = vec![0usize; after.len()];
    for next in after.iter().flatten() {
        waiting[*next] += 1;
    }
    let mut ready: Vec<usize> = (0..after.len()).filter(|at| waiting[*at] == 0).collect();
    let mut placed = 0;
    while let Some(at) = ready.pop() {
        placed += 1;
        for next in &after[at] {
            waiting[*next] -= 1;
            if waiting[*next] == 0 {
                ready.push(*next);
            }
        }
    }
    if placed == after.len() {
        return None;
    }
    let mut before = vec![Vec::new(); after.len()];
    for (at, nexts) in after.iter().enumerate().filter(|(at, _)| waiting[*at] > 0) {
        for next in nexts.iter().filter(|next| waiting[**next] > 0) {
            before[*next].push(at);
        }
    }
    let mut path = vec![(0..after.len()).find(|at| waiting[*at] > 0)?];
    loop {
        let previous = *before[*path.last()?].first()?;
        if let Some(at) = path.iter().position(|held| *held == previous) {
            return Some(path[at..].to_vec());
        }
        path.push(previous);
    }
}

pub fn check(
    all: &[Done],
    lists: &BTreeMap<String, Vec<Id>>,
    shared: &[&str],
) -> Tested<usize> {
    let places = orders(lists)?;
    let mut happened = Vec::new();
    for done in all {
        let landed =
            done.added_to.iter().filter(|key| places.contains_key(&(key.as_str(), done.id))).count();
        if landed != 0 && landed != done.added_to.len() {
            return Err(format!("only a part of a change happened: {done:?}").into());
        }
        if landed == 0 && done.ended.is_some() && !done.added_to.is_empty() {
            return Err(format!("a change that was confirmed is lost: {done:?}").into());
        }
        if landed > 0 || done.ended.is_some() {
            happened.push(done);
        }
    }
    let number: HashMap<Id, usize> =
        happened.iter().enumerate().map(|(at, done)| (done.id, at)).collect();
    let mut after = vec![Vec::new(); happened.len()];
    let mut under_way = Vec::new();
    let known = |id: &Id| {
        number.get(id).copied().ok_or_else(|| format!("nobody admits to adding {id}"))
    };
    for list in lists.values() {
        for pair in list.windows(2) {
            after[known(&pair[0])?].push(known(&pair[1])?);
        }
    }
    for (own, done) in happened.iter().enumerate() {
        for (key, seen) in &done.saw {
            let list = lists.get(key).map_or(&[][..], Vec::as_slice);
            if !list.starts_with(seen) {
                return Err(format!("{} saw {key} as it never was", done.id).into());
            }
            if let Some(last) = seen.last() {
                after[known(last)?].push(own);
            }
            if let Some(next) = list.get(seen.len()).filter(|next| **next != done.id) {
                if may_still_be_under_way(done, key, shared) {
                    under_way.push((own, known(next)?));
                } else {
                    after[own].push(known(next)?);
                }
            }
        }
    }
    let mut dependencies = after.clone();
    for (own, next) in under_way {
        dependencies[own].push(next);
    }
    for (own, done) in happened.iter().enumerate() {
        let Some(ended) = done.ended else { continue };
        for (other, later) in happened.iter().enumerate() {
            if later.began > ended {
                after[own].push(other);
            }
        }
    }
    let logical = find_cycle(&dependencies);
    let is_logical = logical.is_some();
    let Some(cycle) = logical.or_else(|| find_cycle(&after)) else {
        return Ok(happened.len());
    };
    let told: Vec<String> = cycle
        .iter()
        .map(|at| {
            let done = happened[*at];
            let saw: Vec<String> = done
                .saw
                .iter()
                .map(|(key, seen)| format!("{key}@{}", seen.len()))
                .collect();
            format!("{} saw {saw:?} added to {:?}", done.id, done.added_to)
        })
        .collect();
    Err(format!("no order explains this (logical: {is_logical}): {}", told.join("\n  ")).into())
}

#[test]
fn the_checker_notices_what_is_wrong() {
    let now = Instant::now();
    let done = |id: Id, saw: &[(&str, &[Id])], added_to: &[&str]| Done {
        id,
        began: now,
        ended: Some(now),
        saw: saw.iter().map(|(key, seen)| (key.to_string(), seen.to_vec())).collect(),
        added_to: added_to.iter().map(|key| key.to_string()).collect(),
    };
    let lists = |all: &[(&str, &[Id])]| -> BTreeMap<String, Vec<Id>> {
        all.iter().map(|(key, list)| (key.to_string(), list.to_vec())).collect()
    };
    let fine = [done(1, &[("a", &[])], &["a"]), done(2, &[("a", &[1])], &["b"])];
    assert!(check(&fine, &lists(&[("a", &[1]), ("b", &[2])]), &[]).is_ok());
    let skew = [
        done(1, &[("a", &[]), ("b", &[])], &["a"]),
        done(2, &[("a", &[]), ("b", &[])], &["b"]),
    ];
    assert!(check(&skew, &lists(&[("a", &[1]), ("b", &[2])]), &[]).is_err());
    assert!(check(&skew, &lists(&[("a", &[1]), ("b", &[2])]), &["a"]).is_err());
    let lost = [done(1, &[], &["a"])];
    assert!(check(&lost, &lists(&[]), &[]).is_err());
    let torn = [done(1, &[], &["a", "b"])];
    assert!(check(&torn, &lists(&[("a", &[1])]), &[]).is_err());
}
