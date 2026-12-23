use std::collections::VecDeque;

const MAX_NODES: usize = 512;

pub(super) fn layers(parents: &[Vec<usize>]) -> Result<Vec<Vec<usize>>, String> {
    let n = parents.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    if n > MAX_NODES {
        return Err(format!("node count {n} exceeds limit {MAX_NODES}"));
    }

    let mut children = vec![Vec::new(); n];
    let mut indegree = vec![0usize; n];
    let mut seen = vec![usize::MAX; n];

    for (node, deps) in parents.iter().enumerate() {
        for &parent in deps {
            if parent >= n {
                return Err(format!("node {node} has out-of-bounds parent {parent}"));
            }
            if parent == node {
                return Err(format!("node {node} has self-loop"));
            }
            if seen[parent] == node {
                return Err(format!("node {node} has duplicate parent {parent}"));
            }
            seen[parent] = node;
            children[parent].push(node);
        }
        indegree[node] = deps.len();
    }

    let mut queue: VecDeque<usize> = indegree
        .iter()
        .enumerate()
        .filter_map(|(node, &deg)| (deg == 0).then_some(node))
        .collect();
    let mut depth = vec![0usize; n];
    let mut visited = 0usize;

    while let Some(node) = queue.pop_front() {
        visited += 1;
        let next_depth = depth[node] + 1;
        for &child in &children[node] {
            if next_depth > depth[child] {
                depth[child] = next_depth;
            }
            indegree[child] -= 1;
            if indegree[child] == 0 {
                queue.push_back(child);
            }
        }
    }

    if visited != n {
        return Err("cycle detected in dependency graph".to_string());
    }

    let max_depth = depth.iter().copied().max().unwrap_or(0);
    let mut result = vec![Vec::new(); max_depth + 1];
    for (node, &layer) in depth.iter().enumerate() {
        result[layer].push(node);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::layers;

    #[test]
    fn diamond_multi_parent() {
        let g = [vec![], vec![0], vec![0], vec![1, 2], vec![0, 3]];
        assert_eq!(
            layers(&g).unwrap(),
            vec![vec![0], vec![1, 2], vec![3], vec![4]]
        );
    }

    #[test]
    fn unordered_nodes_sorted_within_layers() {
        let g = [vec![3], vec![], vec![1], vec![], vec![0, 2]];
        assert_eq!(layers(&g).unwrap(), vec![vec![1, 3], vec![0, 2], vec![4]]);
    }

    #[test]
    fn rejects_out_of_bounds_cycle_and_limits() {
        assert_eq!(layers(&[]).unwrap(), Vec::<Vec<usize>>::new());
        assert!(layers(&[vec![1]]).is_err());
        assert!(layers(&[vec![0]]).is_err());
        assert!(layers(&[vec![1], vec![0]]).is_err());
        assert!(layers(&[vec![], vec![0, 0]]).is_err());
        assert!(layers(&vec![vec![]; 513]).is_err());
    }
}
