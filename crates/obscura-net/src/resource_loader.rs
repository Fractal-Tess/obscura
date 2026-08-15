use std::{
    collections::{HashMap, VecDeque},
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};

use tokio::sync::watch;
use url::Url;

use crate::client::{RequestCredentials, RequestMode, ResourceRequest, ResourceType, Response};

const DEFAULT_MAX_ENTRIES: usize = 256;
const DEFAULT_MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_CACHEABLE_OBJECT_BYTES: usize = 4 * 1024 * 1024;
const MAX_CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

pub(crate) fn insert_response_header(
    headers: &mut HashMap<String, String>,
    name: &str,
    value: &str,
) {
    let name = name.to_ascii_lowercase();
    if matches!(name.as_str(), "cache-control" | "vary") {
        headers
            .entry(name)
            .and_modify(|current| {
                current.push_str(", ");
                current.push_str(value);
            })
            .or_insert_with(|| value.to_owned());
    } else {
        headers.insert(name, value.to_owned());
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) struct ResourceCacheKey {
    url: String,
    resource_type: ResourceType,
    mode: RequestMode,
    credentials: RequestCredentials,
    initiator: Option<String>,
    referrer: Option<String>,
    user_agent: String,
    max_response_bytes: usize,
}

impl ResourceCacheKey {
    pub(crate) fn new(
        url: &Url,
        request: &ResourceRequest,
        user_agent: String,
        extra_headers: &HashMap<String, String>,
        has_credentials: bool,
    ) -> Option<Self> {
        if request.resource_type != ResourceType::Script
            || !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || has_credentials
            || !extra_headers.is_empty()
        {
            return None;
        }
        let mut cache_url = url.clone();
        cache_url.set_fragment(None);
        Some(Self {
            url: cache_url.to_string(),
            resource_type: request.resource_type,
            mode: request.mode,
            credentials: request.credentials,
            initiator: request
                .initiator
                .as_ref()
                .map(|url| url.origin().ascii_serialization()),
            referrer: request
                .referrer
                .as_ref()
                .map(|url| url.origin().ascii_serialization()),
            user_agent,
            max_response_bytes: request.max_response_bytes,
        })
    }
}

#[derive(Clone)]
struct ResourceCacheEntry {
    response: Response,
    stored_at: Instant,
    expires_at: Instant,
}

struct ResourceCache {
    entries: HashMap<ResourceCacheKey, ResourceCacheEntry>,
    insertion_order: VecDeque<ResourceCacheKey>,
    body_bytes: usize,
    max_entries: usize,
    max_bytes: usize,
    max_object_bytes: usize,
}

impl Default for ResourceCache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            insertion_order: VecDeque::new(),
            body_bytes: 0,
            max_entries: DEFAULT_MAX_ENTRIES,
            max_bytes: DEFAULT_MAX_BYTES,
            max_object_bytes: MAX_CACHEABLE_OBJECT_BYTES,
        }
    }
}

#[derive(Default)]
struct ResourceLoaderState {
    cache: ResourceCache,
    shared_fetches: HashMap<ResourceCacheKey, SharedFetchSender>,
}

#[derive(Clone)]
pub(crate) enum SharedFetchOutcome {
    Cacheable(Response),
    RetryUncoalesced,
}

type SharedFetchSender = watch::Sender<Option<SharedFetchOutcome>>;

#[derive(Default)]
pub(crate) struct ResourceLoader {
    state: Mutex<ResourceLoaderState>,
}

pub(crate) enum ResourceAcquisition<'a> {
    Cached(Response),
    Follower(watch::Receiver<Option<SharedFetchOutcome>>),
    Leader(ResourceFetchLeader<'a>),
}

pub(crate) struct ResourceFetchLeader<'a> {
    loader: &'a ResourceLoader,
    key: ResourceCacheKey,
    sender: SharedFetchSender,
    finished: bool,
}

impl ResourceLoader {
    pub(crate) fn acquire(&self, key: ResourceCacheKey) -> ResourceAcquisition<'_> {
        let mut state = self.state();
        if let Some(response) = state.cache.get(&key) {
            tracing::debug!(
                resource_type = ?key.resource_type,
                "browser resource cache hit"
            );
            return ResourceAcquisition::Cached(response);
        }
        if let Some(sender) = state.shared_fetches.get(&key) {
            return ResourceAcquisition::Follower(sender.subscribe());
        }
        let (sender, _receiver) = watch::channel(None);
        state.shared_fetches.insert(key.clone(), sender.clone());
        ResourceAcquisition::Leader(ResourceFetchLeader {
            loader: self,
            key,
            sender,
            finished: false,
        })
    }

    pub(crate) fn set_limits(&self, max_entries: usize, max_bytes: usize) {
        let mut state = self.state();
        state.cache.max_entries = max_entries;
        state.cache.max_bytes = max_bytes;
        state.cache.max_object_bytes = MAX_CACHEABLE_OBJECT_BYTES.min(max_bytes / 4);
        state.cache.evict_to_limits();
    }

    #[cfg(test)]
    pub(crate) fn has_waiting_follower(&self) -> bool {
        self.state()
            .shared_fetches
            .values()
            .any(|sender| sender.receiver_count() > 0)
    }

    fn state(&self) -> MutexGuard<'_, ResourceLoaderState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl ResourceFetchLeader<'_> {
    pub(crate) fn finish(mut self, response: Option<&Response>) {
        let outcome = response
            .and_then(|response| {
                response_cache_lifetime(response).map(|lifetime| (response, lifetime))
            })
            .map_or(
                SharedFetchOutcome::RetryUncoalesced,
                |(response, lifetime)| {
                    self.loader
                        .state()
                        .cache
                        .insert(self.key.clone(), response.clone(), lifetime);
                    SharedFetchOutcome::Cacheable(response.clone())
                },
            );
        self.loader.state().shared_fetches.remove(&self.key);
        let _ = self.sender.send(Some(outcome));
        self.finished = true;
    }
}

impl Drop for ResourceFetchLeader<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.loader.state().shared_fetches.remove(&self.key);
        let _ = self.sender.send(Some(SharedFetchOutcome::RetryUncoalesced));
    }
}

impl ResourceCache {
    fn get(&mut self, key: &ResourceCacheKey) -> Option<Response> {
        let entry = self.entries.get(key)?;
        if entry.expires_at <= Instant::now() {
            let expired = self.entries.remove(key)?;
            self.body_bytes = self.body_bytes.saturating_sub(expired.response.body.len());
            self.insertion_order.retain(|queued| queued != key);
            return None;
        }
        let mut response = entry.response.clone();
        let resident = entry.stored_at.elapsed();
        let resident_age = resident
            .as_secs()
            .saturating_add(u64::from(resident.subsec_nanos() > 0));
        let origin_age = response
            .header("age")
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(0);
        response.headers.insert(
            "age".to_owned(),
            origin_age.saturating_add(resident_age).to_string(),
        );
        Some(response)
    }

    fn insert(&mut self, key: ResourceCacheKey, response: Response, lifetime: Duration) {
        let response_bytes = response.body.len();
        let stored_at = Instant::now();
        let Some(expires_at) = stored_at.checked_add(lifetime.min(MAX_CACHE_TTL)) else {
            return;
        };
        if self.max_entries == 0
            || response_bytes > self.max_bytes
            || response_bytes > self.max_object_bytes
        {
            return;
        }
        if let Some(previous) = self.entries.remove(&key) {
            self.body_bytes = self.body_bytes.saturating_sub(previous.response.body.len());
            self.insertion_order.retain(|queued| queued != &key);
        }
        while self.entries.len() >= self.max_entries
            || self.body_bytes.saturating_add(response_bytes) > self.max_bytes
        {
            let Some(oldest) = self.insertion_order.pop_front() else {
                break;
            };
            if let Some(entry) = self.entries.remove(&oldest) {
                self.body_bytes = self.body_bytes.saturating_sub(entry.response.body.len());
            }
        }
        self.body_bytes = self.body_bytes.saturating_add(response_bytes);
        self.insertion_order.push_back(key.clone());
        self.entries.insert(
            key,
            ResourceCacheEntry {
                response,
                stored_at,
                expires_at,
            },
        );
    }

    fn evict_to_limits(&mut self) {
        while self.entries.len() > self.max_entries || self.body_bytes > self.max_bytes {
            let Some(oldest) = self.insertion_order.pop_front() else {
                break;
            };
            if let Some(entry) = self.entries.remove(&oldest) {
                self.body_bytes = self.body_bytes.saturating_sub(entry.response.body.len());
            }
        }
    }
}

fn response_cache_lifetime(response: &Response) -> Option<Duration> {
    if !(200..300).contains(&response.status)
        || !response.redirected_from.is_empty()
        || response.header("set-cookie").is_some()
        || response.header("vary").is_some_and(|vary| {
            vary.split(',').any(|name| {
                let name = name.trim();
                name == "*" || name.eq_ignore_ascii_case("referer")
            })
        })
    {
        return None;
    }
    let cache_control = response.header("cache-control")?;
    let mut is_public = false;
    let mut max_age = None;
    let mut shared_max_age = None;
    for directive in cache_control.split(',').map(str::trim) {
        let lower = directive.to_ascii_lowercase();
        if matches!(lower.as_str(), "no-store" | "no-cache" | "private") {
            return None;
        }
        if lower == "public" {
            is_public = true;
        }
        if let Some(value) = lower.strip_prefix("s-maxage=") {
            shared_max_age = value.trim_matches('"').parse::<u64>().ok();
        } else if let Some(value) = lower.strip_prefix("max-age=") {
            max_age = value.trim_matches('"').parse::<u64>().ok();
        }
    }
    if !is_public {
        return None;
    }
    let max_age = shared_max_age.or(max_age);
    let age = response
        .header("age")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(0);
    max_age
        .and_then(|seconds| seconds.checked_sub(age))
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn script_request(page: &str) -> ResourceRequest {
        ResourceRequest::subresource(ResourceType::Script, &Url::parse(page).unwrap())
    }

    #[test]
    fn cache_key_reuses_resources_across_same_origin_pages() {
        let script = Url::parse("https://example.com/app.js").unwrap();
        let first = ResourceCacheKey::new(
            &script,
            &script_request("https://example.com/one"),
            "test-agent".into(),
            &HashMap::new(),
            false,
        );
        let second = ResourceCacheKey::new(
            &script,
            &script_request("https://example.com/two"),
            "test-agent".into(),
            &HashMap::new(),
            false,
        );

        assert_eq!(first, second);
    }

    #[test]
    fn cache_key_separates_cross_origin_pages() {
        let script = Url::parse("https://cdn.example/app.js").unwrap();
        let first = ResourceCacheKey::new(
            &script,
            &script_request("https://first.example/page"),
            "test-agent".into(),
            &HashMap::new(),
            false,
        );
        let second = ResourceCacheKey::new(
            &script,
            &script_request("https://second.example/page"),
            "test-agent".into(),
            &HashMap::new(),
            false,
        );

        assert_ne!(first, second);
    }

    #[test]
    fn duplicate_cache_control_preserves_no_store() {
        let mut headers = HashMap::new();
        insert_response_header(&mut headers, "Cache-Control", "public, max-age=3600");
        insert_response_header(&mut headers, "Cache-Control", "no-store");
        let response = Response {
            url: Url::parse("https://example.com/app.js").unwrap(),
            status: 200,
            headers,
            body: Vec::new(),
            redirected_from: Vec::new(),
        };

        assert!(response_cache_lifetime(&response).is_none());
    }

    #[test]
    fn restrictive_shared_directives_override_public_freshness() {
        for cache_control in [
            "public, private, max-age=3600",
            "public, max-age=3600, s-maxage=0",
        ] {
            let response = Response {
                url: Url::parse("https://example.com/app.js").unwrap(),
                status: 200,
                headers: HashMap::from([("cache-control".into(), cache_control.into())]),
                body: Vec::new(),
                redirected_from: Vec::new(),
            };
            assert!(response_cache_lifetime(&response).is_none());
        }
    }

    #[test]
    fn response_without_public_directive_is_not_shared() {
        let response = Response {
            url: Url::parse("https://example.com/app.js").unwrap(),
            status: 200,
            headers: HashMap::from([("cache-control".into(), "private, max-age=3600".into())]),
            body: Vec::new(),
            redirected_from: Vec::new(),
        };

        assert!(response_cache_lifetime(&response).is_none());
    }

    #[test]
    fn response_age_reduces_remaining_freshness() {
        let response = Response {
            url: Url::parse("https://example.com/app.js").unwrap(),
            status: 200,
            headers: HashMap::from([
                ("cache-control".into(), "public, max-age=60".into()),
                ("age".into(), "40".into()),
            ]),
            body: Vec::new(),
            redirected_from: Vec::new(),
        };

        assert_eq!(
            response_cache_lifetime(&response),
            Some(Duration::from_secs(20))
        );
    }

    #[test]
    fn cache_hits_report_resident_age() {
        let key = ResourceCacheKey::new(
            &Url::parse("https://example.com/app.js").unwrap(),
            &script_request("https://example.com/page"),
            "test-agent".into(),
            &HashMap::new(),
            false,
        )
        .unwrap();
        let response = Response {
            url: Url::parse("https://example.com/app.js").unwrap(),
            status: 200,
            headers: HashMap::from([
                ("cache-control".into(), "public, max-age=60".into()),
                ("age".into(), "4".into()),
            ]),
            body: Vec::new(),
            redirected_from: Vec::new(),
        };
        let mut cache = ResourceCache::default();
        cache.insert(key.clone(), response, Duration::from_secs(56));
        cache.entries.get_mut(&key).unwrap().stored_at -= Duration::from_secs(10);

        let cached = cache.get(&key).unwrap();
        let age = cached.header("age").unwrap().parse::<u64>().unwrap();
        assert!((14..=15).contains(&age));
    }

    #[test]
    fn vary_referer_response_is_not_cached_across_pages() {
        let response = Response {
            url: Url::parse("https://example.com/app.js").unwrap(),
            status: 200,
            headers: HashMap::from([
                ("cache-control".into(), "public, max-age=3600".into()),
                ("vary".into(), "Referer".into()),
            ]),
            body: Vec::new(),
            redirected_from: Vec::new(),
        };

        assert!(response_cache_lifetime(&response).is_none());
    }
}
