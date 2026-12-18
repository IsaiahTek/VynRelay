use std::collections::{HashMap, HashSet};

/// Manages topic subscriptions and hierarchical wildcard matching.
///
/// Wildcard rules (per `server/SPEC.md` Section 4.1):
/// - Segments are separated by `.`.
/// - `*` matches exactly one segment at that position.
/// - `#` matches zero or more remaining segments (tail wildcard or standalone `#`).
#[derive(Debug, Default)]
pub struct TopicManager {
    subscriptions: HashMap<String, HashSet<String>>,
}

impl TopicManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(&mut self, client_id: &str, topic: &str) {
        self.subscriptions
            .entry(topic.to_string())
            .or_default()
            .insert(client_id.to_string());
    }

    pub fn unsubscribe(&mut self, client_id: &str, topic: &str) {
        if let Some(clients) = self.subscriptions.get_mut(topic) {
            clients.remove(client_id);
            if clients.is_empty() {
                self.subscriptions.remove(topic);
            }
        }
    }

    pub fn unsubscribe_all(&mut self, client_id: &str) {
        self.subscriptions.retain(|_, clients| {
            clients.remove(client_id);
            !clients.is_empty()
        });
    }

    pub fn get_subscribers(&self, topic: &str) -> HashSet<String> {
        self.subscriptions.get(topic).cloned().unwrap_or_default()
    }

    pub fn get_matching_subscribers(&self, topic: &str) -> HashSet<String> {
        let mut subscribers = HashSet::new();
        for (pattern, clients) in &self.subscriptions {
            if Self::matches(pattern, topic) {
                subscribers.extend(clients.iter().cloned());
            }
        }
        subscribers
    }

    pub fn matches(pattern: &str, topic: &str) -> bool {
        if pattern == topic || pattern == "#" {
            return true;
        }

        let pattern_parts: Vec<&str> = pattern.split('.').collect();
        let topic_parts: Vec<&str> = topic.split('.').collect();

        for (i, p) in pattern_parts.iter().enumerate() {
            if *p == "#" {
                return true;
            }
            if *p == "*" {
                if i >= topic_parts.len() {
                    return false;
                }
                continue;
            }
            if i >= topic_parts.len() || *p != topic_parts[i] {
                return false;
            }
        }

        pattern_parts.len() == topic_parts.len()
    }
}

#[cfg(test)]
mod tests {
    use super::TopicManager;

    #[test]
    fn matches_exact_and_wildcards() {
        assert!(TopicManager::matches("a.b.c", "a.b.c"));
        assert!(!TopicManager::matches("a.b.c", "a.b.d"));
        assert!(TopicManager::matches("#", "a.b.c"));
        assert!(TopicManager::matches("a.#", "a.b.c"));
        assert!(TopicManager::matches("a.#", "a"));
        assert!(TopicManager::matches("a.b.*", "a.b.c"));
        assert!(!TopicManager::matches("a.b.*", "a.b"));
        assert!(!TopicManager::matches("a.b.*", "a.b.c.d"));
        assert!(TopicManager::matches("a.*.c", "a.x.c"));
        assert!(!TopicManager::matches("a.*.c", "a.x.y.c"));
    }

    #[test]
    fn subscribe_and_unsubscribe() {
        let mut tm = TopicManager::new();
        tm.subscribe("c1", "orders.*");
        tm.subscribe("c2", "orders.created");
        tm.subscribe("c3", "#");

        let matched = tm.get_matching_subscribers("orders.created");
        assert!(matched.contains("c1"));
        assert!(matched.contains("c2"));
        assert!(matched.contains("c3"));

        tm.unsubscribe("c2", "orders.created");
        let matched = tm.get_matching_subscribers("orders.created");
        assert!(!matched.contains("c2"));
        assert!(matched.contains("c1"));

        tm.unsubscribe_all("c1");
        let matched = tm.get_matching_subscribers("orders.created");
        assert!(!matched.contains("c1"));
        assert!(matched.contains("c3"));
    }
}
