//! Appends events durably, then wakes followers and the router. Followers read committed rows by
//! cursor, so wake-ups can coalesce without retaining a second copy of event bodies.

use std::sync::Arc;

use tokio::sync::{Notify, watch};

use crate::store::{Apply, EventRecord, NewEvent, Store, StoreError};

#[derive(Clone)]
pub(crate) struct Stream {
    store: Store,
    live: watch::Sender<()>,
    route_wake: Arc<Notify>,
}

impl Stream {
    pub(crate) fn new(store: Store, route_wake: Arc<Notify>) -> Self {
        let (live, _) = watch::channel(());
        Self {
            store,
            live,
            route_wake,
        }
    }

    /// Appends events in one transaction and returns them with their IDs.
    pub(crate) async fn append(
        &self,
        events: Vec<NewEvent>,
    ) -> Result<Vec<EventRecord>, StoreError> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        let records = self.store.append_events(events).await?;
        self.publish(&records);
        Ok(records)
    }

    /// Commits events and job state together, then publishes only the committed records.
    pub(crate) async fn apply(&self, state: Apply) -> Result<Vec<EventRecord>, StoreError> {
        let records = self.store.commit(state).await?;
        self.publish(&records);
        Ok(records)
    }

    fn publish(&self, records: &[EventRecord]) {
        if !records.is_empty() {
            self.wake_after_commit();
        }
    }

    /// Wakes followers for an event committed together with a write outside the job store.
    pub(crate) fn wake_after_commit(&self) {
        self.live.send_replace(());
        self.route_wake.notify_one();
    }

    /// Subscribes to wake-ups when new events have committed.
    pub(crate) fn subscribe(&self) -> watch::Receiver<()> {
        self.live.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::tests::{event, open_temp};

    #[tokio::test]
    async fn followers_read_committed_events_after_a_wake() {
        let (store, _writer, _dir) = open_temp("stream-shared");
        let stream = Stream::new(store.clone(), Arc::new(Notify::new()));
        let first = stream.subscribe();
        let second = stream.subscribe();
        let mut rich = event("j", "run.done", &[]);
        rich.body = Some("body".repeat(16 * 1024));
        rich.body_path = Some("/private/body.txt".into());
        rich.fields = Some(r#"{"result":"done"}"#.into());
        rich.urgent = true;
        let records = stream
            .append(vec![rich, event("j", "run.failed", &[])])
            .await
            .unwrap();
        assert!(records[0].id < records[1].id);
        let read = async |mut follower: watch::Receiver<()>| {
            tokio::time::timeout(std::time::Duration::from_secs(1), follower.changed())
                .await
                .unwrap()
                .unwrap();
            store.read(|r| r.events_after(0, 10)).await.unwrap()
        };
        assert_eq!(read(first).await, records);
        assert_eq!(read(second).await, records);
    }

    #[tokio::test]
    async fn a_byte_limited_follower_drains_the_backlog_without_a_new_wake() {
        let (store, _writer, _dir) = open_temp("stream-bodies");
        let records = store
            .append_events(
                (0..24)
                    .map(|n| {
                        let mut row = event("j", "run.done", &[]);
                        row.body = Some(format!("{n}:{}", "x".repeat(60 * 1024)));
                        row
                    })
                    .collect(),
            )
            .await
            .unwrap();
        let all = store
            .read(|r| {
                let mut at = 0;
                let mut all = Vec::new();
                loop {
                    let batch = r.follow_batch(at, None)?;
                    for row in batch.events {
                        assert!(row.id > at);
                        at = row.id;
                        all.push(row);
                    }
                    if !batch.full {
                        return Ok(all);
                    }
                }
            })
            .await
            .unwrap();
        assert_eq!(all, records);
    }

    #[tokio::test]
    async fn first_follow_frame_counts_toward_the_page_and_cursor() {
        let (store, _writer, _dir) = open_temp("stream-first");
        let records = store
            .append_events((0..257).map(|_| event("j", "run.done", &[])).collect())
            .await
            .unwrap();
        let (head, first) = tokio::sync::oneshot::channel();
        let page = store
            .read(move |r| r.follow_batch(0, Some(head)))
            .await
            .unwrap();
        assert!(page.full);
        let cursor = page.through.unwrap();
        assert_eq!(page.events.last().unwrap().id, cursor);
        let rest = store
            .read(move |r| r.follow_batch(cursor, None))
            .await
            .unwrap();
        let mut received = vec![first.await.unwrap()];
        received.extend(page.events);
        received.extend(rest.events);
        assert_eq!(received, records);

        let (head, first) = tokio::sync::oneshot::channel();
        let last = rest.through.unwrap();
        let empty = store
            .read(move |r| r.follow_batch(last, Some(head)))
            .await
            .unwrap();
        assert!(first.await.is_err());
        assert!(empty.through.is_none() && empty.events.is_empty() && !empty.full);
    }

    #[tokio::test]
    async fn a_large_first_frame_advances_even_with_an_empty_page_tail() {
        let (store, _writer, _dir) = open_temp("stream-head-body");
        let mut large = event("j", "run.done", &[]);
        large.body = Some("x".repeat(300 * 1024));
        let records = store
            .append_events(vec![large, event("j", "run.failed", &[])])
            .await
            .unwrap();
        let (head, first) = tokio::sync::oneshot::channel();
        let page = store
            .read(move |r| r.follow_batch(0, Some(head)))
            .await
            .unwrap();
        assert!(page.full && page.events.is_empty());
        let cursor = page.through.unwrap();
        let rest = store
            .read(move |r| r.follow_batch(cursor, None))
            .await
            .unwrap();
        assert_eq!(first.await.unwrap(), records[0]);
        assert_eq!(rest.events, records[1..]);
    }

    #[tokio::test]
    async fn coalesced_wakes_preserve_all_events_after_cursor() {
        let (store, _writer, _dir) = open_temp("stream-coalesced");
        let stream = Stream::new(store.clone(), Arc::new(Notify::new()));
        let mut live = stream.subscribe();
        stream
            .append(vec![event("j", "run.done", &[])])
            .await
            .unwrap();
        drop(live.borrow_and_update());
        let cursor = store
            .read(crate::store::Reads::last_event_id)
            .await
            .unwrap();
        let mut records = stream
            .append(vec![event("j", "run.done", &[])])
            .await
            .unwrap();
        records.extend(
            stream
                .append(vec![event("j", "run.failed", &[])])
                .await
                .unwrap(),
        );
        assert!(live.has_changed().unwrap());
        live.changed().await.unwrap();
        assert!(!live.has_changed().unwrap(), "both appends share one wake");
        let recovered = store
            .read(move |r| r.events_after(cursor, 10))
            .await
            .unwrap();
        assert_eq!(recovered, records);
    }
}
