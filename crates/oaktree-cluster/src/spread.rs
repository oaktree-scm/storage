use crate::command::NodeId;
use oaktree_storage::placement::{SHARED, Shard};
use std::collections::{BTreeMap, BTreeSet};

pub type Spread = BTreeMap<Shard, Vec<NodeId>>;
type Load = BTreeMap<NodeId, usize>;

fn least(load: &Load, may_take: impl Fn(NodeId) -> bool) -> Option<NodeId> {
    let able = load.iter().filter(|(node, _)| may_take(**node));
    able.min_by_key(|(_, count)| **count).map(|(node, _)| *node)
}

fn shift(load: &mut Load, from: NodeId, to: NodeId) {
    load.entry(from).and_modify(|count| *count -= 1);
    load.entry(to).and_modify(|count| *count += 1);
}

fn even_out(spread: &mut Spread, load: &mut Load) {
    while let Some((from, most)) = load.iter().max_by_key(|(_, count)| **count).map(|(n, c)| (*n, *c))
        && let Some(to) = least(load, |_| true)
        && most > load[&to] + 1
    {
        let movable = spread
            .iter_mut()
            .filter(|(shard, nodes)| {
                **shard != SHARED && nodes.contains(&from) && !nodes.contains(&to)
            })
            .map(|(_, nodes)| nodes)
            .min_by_key(|nodes| nodes.first() == Some(&from));
        let Some(nodes) = movable else {
            return;
        };
        nodes.retain(|node| *node != from);
        nodes.push(to);
        shift(load, from, to);
    }
}

fn share_leading(spread: &mut Spread, staying: &BTreeSet<NodeId>, copies: usize) {
    let mut leading: Load = staying.iter().map(|node| (*node, 0)).collect();
    for first in spread.values().filter_map(|nodes| nodes.first()) {
        leading.entry(*first).and_modify(|count| *count += 1);
    }
    let mut has_changed = true;
    while std::mem::take(&mut has_changed) {
        for nodes in spread.values_mut() {
            let voters = nodes.len().min(copies);
            let Some(from) = nodes.first().copied() else {
                continue;
            };
            if let Some(to) = least(&leading, |node| nodes[..voters].contains(&node))
                && leading[&from] > leading[&to] + 1
                && let Some(at) = nodes.iter().position(|node| *node == to)
            {
                nodes.swap(0, at);
                shift(&mut leading, from, to);
                has_changed = true;
            }
        }
    }
}

pub fn spread(now: &Spread, staying: &BTreeSet<NodeId>, copies: usize) -> Spread {
    let mut next = now.clone();
    let mut load: Load = staying.iter().map(|node| (*node, 0)).collect();
    for (shard, nodes) in &mut next {
        nodes.retain(|node| staying.contains(node));
        if *shard == SHARED {
            let new: Vec<NodeId> =
                staying.iter().filter(|node| !nodes.contains(node)).copied().collect();
            nodes.extend(new);
            continue;
        }
        nodes.truncate(copies);
        for node in nodes {
            load.entry(*node).and_modify(|count| *count += 1);
        }
    }
    for (_, nodes) in next.iter_mut().filter(|(shard, _)| **shard != SHARED) {
        while nodes.len() < copies
            && let Some(node) = least(&load, |node| !nodes.contains(&node))
        {
            nodes.push(node);
            load.entry(node).and_modify(|count| *count += 1);
        }
    }
    even_out(&mut next, &mut load);
    share_leading(&mut next, staying, copies);
    next
}

#[cfg(test)]
mod tests {
    use super::*;

    const COPIES: usize = 3;

    fn gap(counts: impl Iterator<Item = usize> + Clone) -> usize {
        counts.clone().max().unwrap_or(0) - counts.min().unwrap_or(0)
    }

    fn check(now: &Spread, staying: &BTreeSet<NodeId>, place: &str) {
        let copies = COPIES.min(staying.len());
        for (shard, nodes) in now {
            let unique: BTreeSet<NodeId> = nodes.iter().copied().collect();
            assert!(unique.is_subset(staying) && unique.len() == nodes.len(), "{place}");
            let expected = if *shard == SHARED { staying.len() } else { copies };
            assert_eq!(nodes.len(), expected, "{place}");
        }
        let held = staying.iter().map(|node| {
            now.iter().filter(|(shard, nodes)| **shard != SHARED && nodes.contains(node)).count()
        });
        assert!(gap(held.clone()) <= 1, "{place}: {:?}", held.collect::<Vec<_>>());
        assert_eq!(&spread(now, staying, COPIES), now, "{place}: it never rests");
    }

    fn arrivals(before: &Spread, after: &Spread) -> usize {
        let new = |(shard, nodes): (&Shard, &Vec<NodeId>)| {
            nodes.iter().filter(|node| !before[shard].contains(node)).count()
        };
        after.iter().filter(|(shard, _)| **shard != SHARED).map(new).sum()
    }

    fn id(turn: u64) -> NodeId {
        (turn + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
    }

    #[test]
    fn shards_and_their_leaders_are_spread_evenly_and_moved_rarely() {
        for shards in [1, 2, 4, 6, 16, 61] {
            let mut staying = BTreeSet::from([id(0)]);
            let mut now: Spread = (SHARED..=shards).map(|shard| (shard, vec![id(0)])).collect();
            for turn in 1..12 {
                staying.insert(id(turn));
                let next = spread(&now, &staying, COPIES);
                let place = format!("{shards} shards, {} nodes", staying.len());
                check(&next, &staying, &place);
                if staying.len() > COPIES {
                    let fair = (shards as usize * COPIES).div_ceil(staying.len());
                    assert!(arrivals(&now, &next) <= fair, "{place}");
                }
                let leading = staying
                    .iter()
                    .map(|node| next.values().filter(|nodes| nodes[0] == *node).count());
                assert!(gap(leading.clone()) <= 2, "{place}: {:?}", leading.collect::<Vec<_>>());
                now = next;
            }
            for turn in [3, 0, 7, 11, 1, 5, 2, 9, 4] {
                staying.remove(&id(turn));
                let next = spread(&now, &staying, COPIES);
                check(&next, &staying, &format!("{shards} shards, without {turn}"));
                now = next;
            }
        }
    }
}
